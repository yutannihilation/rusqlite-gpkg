use crate::Value;
use crate::bounds::Bounds;
use crate::conversions::encoded_geometry_type;
use crate::error::{GpkgError, Result};
use crate::ogc_sql::{
    SQL_SELECT_GEOMETRY_COLUMN_META, sql_count_rows, sql_delete_all, sql_delete_row,
    sql_insert_row, sql_update_row,
};
use crate::rtree::{
    Cell, drop_rtree_triggers, geometry_extent, has_rtree, read_rtree_entries, rebuild_rtree,
};
use crate::types::{ColumnSpec, DimensionSpec, GeometryTypeSpec, params_from_row};
use geo_traits::GeometryTrait;
use std::collections::HashMap;
use std::rc::Rc;
use wkb::reader::Dimension;

use super::collected_rows::CollectedRows;
use super::contents::{ContentsState, Deferral};
use super::primary_key::InsertStatement;
use super::transaction::Transaction;
use super::{
    EncodedGeometry, GpkgFeature, GpkgLayerReader, MaybeGeometry, geometry_to_gpkg_geometry,
};

use crate::GpkgFeatureBatchIterator;
use crate::GpkgFeatureRef;

#[derive(Debug)]
/// A GeoPackage layer with geometry metadata and column specs.
pub struct GpkgLayer {
    pub(super) conn: Rc<rusqlite::Connection>,
    pub(super) is_read_only: bool,
    // Read-only outside the crate: the cached SQL and index below depend on these.
    pub(super) layer_name: String,
    pub(super) geometry_column: String,
    pub(super) primary_key: ColumnSpec,
    pub(super) geometry_type: GeometryTypeSpec,
    pub(super) geometry_dimension: DimensionSpec,
    pub(super) srs_id: i32,
    pub(super) property_columns: Vec<ColumnSpec>,
    pub(super) property_index_by_name: Rc<HashMap<String, usize>>,
    pub(super) insert_statement: InsertStatement,
    pub(super) update_sql: String,
    pub(super) contents_state: ContentsState,
}

impl GpkgLayer {
    /// The name of the layer, which is also the name of its table.
    pub fn layer_name(&self) -> &str {
        &self.layer_name
    }

    /// The name of the geometry column.
    pub fn geometry_column(&self) -> &str {
        &self.geometry_column
    }

    /// The name of the primary key column.
    pub fn primary_key_column(&self) -> &str {
        &self.primary_key().name
    }

    /// The primary key column with its declared type, which can be any type.
    pub(crate) fn primary_key(&self) -> &ColumnSpec {
        &self.primary_key
    }

    /// The geometry type of the layer.
    pub fn geometry_type(&self) -> GeometryTypeSpec {
        self.geometry_type
    }

    /// Whether the geometries of the layer have Z and M values.
    ///
    /// This is as of when the layer was opened. `ArrowGpkgWriter` can make Z and M
    /// optional later, which [`insert()`](Self::insert) and
    /// [`update()`](Self::update) take into account.
    pub fn geometry_dimension(&self) -> DimensionSpec {
        self.geometry_dimension
    }

    /// The `srs_id` in `gpkg_spatial_ref_sys`. It can be negative: `-1` is the
    /// undefined Cartesian SRS.
    pub fn srs_id(&self) -> i32 {
        self.srs_id
    }

    /// The property columns, in the order of [`GpkgFeature::properties()`].
    ///
    /// The geometry column and the primary key column are not included.
    pub fn property_columns(&self) -> &[ColumnSpec] {
        &self.property_columns
    }

    /// Read only some of the property columns.
    ///
    /// The methods of the returned [`GpkgLayerReader`] read the features in
    /// the same ways as those of the layer, but the features have only the
    /// given properties, in the given order. The ID and the geometry are
    /// always read. With an empty slice, only they are.
    ///
    /// The other columns are not read from the database, so this is faster if
    /// the layer has many columns, or long text or blob values, that are not
    /// needed.
    ///
    /// This returns [`GpkgError::MissingProperty`] if the layer has no property
    /// column of a given name. The geometry column and the primary key column
    /// are not properties.
    ///
    /// Example:
    /// ```no_run
    /// use rusqlite_gpkg::Gpkg;
    ///
    /// let gpkg = Gpkg::open_read_only("data/example.gpkg")?;
    /// let layer = gpkg.get_layer("points")?;
    /// for feature in layer.select_columns(&["name"])?.features()? {
    ///     let _geom = feature.geometry()?;
    ///     let _name = feature.property("name");
    /// }
    /// # Ok::<(), rusqlite_gpkg::GpkgError>(())
    /// ```
    pub fn select_columns(&self, columns: &[&str]) -> Result<GpkgLayerReader<'_>> {
        GpkgLayerReader::with_columns(self, columns)
    }

    /// The reader of all the property columns.
    pub(crate) fn reader(&self) -> GpkgLayerReader<'_> {
        GpkgLayerReader::new(self)
    }

    /// Return all the features in the layer.
    ///
    /// Example:
    /// ```no_run
    /// use rusqlite_gpkg::Gpkg;
    ///
    /// let gpkg = Gpkg::open_read_only("data/example.gpkg")?;
    /// let layer = gpkg.get_layer("points")?;
    /// for feature in layer.features()? {
    ///     let _id = feature.id();
    ///     let _geom = feature.geometry()?;
    /// }
    /// # Ok::<(), rusqlite_gpkg::GpkgError>(())
    /// ```
    ///
    /// ## Why does this return a vector instead of an iterator?
    ///
    /// I was hoping we could avoid allocation here, but it seems rusqlite's
    /// API requires allocation.
    ///
    /// To visit the features one at a time without collecting them, use
    /// [`for_each_feature()`](Self::for_each_feature).
    pub fn features(&self) -> Result<Vec<GpkgFeature>> {
        self.reader().features()
    }

    /// Return the features whose bounding box intersects the given box,
    /// `[min_x, min_y, max_x, max_y]`, in the coordinates of the layer.
    ///
    /// It is the bounding box of a feature that is compared, not its shape, so
    /// use this to narrow down the candidates for an exact test. A feature
    /// that only touches the box is returned. A feature without a geometry or
    /// with an empty one is not, and neither is a curve without an envelope (see
    /// [`GeometryTypeSpec::Other`]).
    ///
    /// The features are found through the R-tree spatial index of the layer.
    /// Without one, the bounds of all the geometries are read instead, which
    /// is slower. If the index was bypassed by another tool, call
    /// [`rebuild_spatial_index()`](Self::rebuild_spatial_index) first.
    ///
    /// Example:
    /// ```no_run
    /// use rusqlite_gpkg::Gpkg;
    ///
    /// let gpkg = Gpkg::open_read_only("data/example.gpkg")?;
    /// let layer = gpkg.get_layer("points")?;
    /// for feature in layer.features_in_bbox([139.0, 35.0, 140.0, 36.0])? {
    ///     let _id = feature.id();
    ///     let _geom = feature.geometry()?;
    /// }
    /// # Ok::<(), rusqlite_gpkg::GpkgError>(())
    /// ```
    pub fn features_in_bbox(&self, bbox: [f64; 4]) -> Result<Vec<GpkgFeature>> {
        self.reader().features_in_bbox(bbox)
    }

    /// Return the number of features in the layer, including the ones without
    /// a geometry.
    ///
    /// Example:
    /// ```no_run
    /// use rusqlite_gpkg::Gpkg;
    ///
    /// let gpkg = Gpkg::open_read_only("data/example.gpkg")?;
    /// let layer = gpkg.get_layer("points")?;
    /// println!("{} features", layer.feature_count()?);
    /// # Ok::<(), rusqlite_gpkg::GpkgError>(())
    /// ```
    pub fn feature_count(&self) -> Result<u64> {
        let count: i64 = self
            .conn
            .query_row(&sql_count_rows(&self.layer_name), [], |row| row.get(0))?;
        // COUNT(*) is never negative.
        Ok(count as u64)
    }

    /// Return the bounding box of all the features in the layer,
    /// `[min_x, min_y, max_x, max_y]`, or `None` if no feature has a geometry
    /// that is not empty.
    ///
    /// This is computed by reading every geometry of the layer. It is not the
    /// extent recorded in `gpkg_contents` for other tools, which can be larger:
    /// [`insert()`](Self::insert) and [`update()`](Self::update) grow that one
    /// to include the new geometry, but don't shrink it when a geometry is
    /// replaced, and neither does [`delete()`](Self::delete).
    /// [`bulk_write()`](Self::bulk_write) and
    /// [`rebuild_spatial_index()`](Self::rebuild_spatial_index) make it exact.
    /// Unlike this one, it leaves out infinite coordinates.
    ///
    /// Example:
    /// ```no_run
    /// use rusqlite_gpkg::Gpkg;
    ///
    /// let gpkg = Gpkg::open_read_only("data/example.gpkg")?;
    /// let layer = gpkg.get_layer("points")?;
    /// if let Some([min_x, min_y, max_x, max_y]) = layer.extent()? {
    ///     println!("{min_x} {min_y} {max_x} {max_y}");
    /// }
    /// # Ok::<(), rusqlite_gpkg::GpkgError>(())
    /// ```
    pub fn extent(&self) -> Result<Option<[f64; 4]>> {
        let extent = geometry_extent(
            &self.conn,
            &self.layer_name,
            &self.geometry_column,
            &self.primary_key.name,
        )?;
        Ok(extent.map(Bounds::to_extent))
    }

    /// Return an iterator that yields features in batches.
    ///
    /// This is intended for large layers where allocating a single `Vec<GpkgFeature>`
    /// could be expensive. Each iterator item is a `Vec<GpkgFeature>` with up to
    /// `batch_size` features. `batch_size` must be greater than zero; otherwise, this
    /// returns [`GpkgError::InvalidBatchSize`].
    ///
    /// Each batch is a query of its own, which continues after the primary key
    /// of the last feature of the previous batch. So, the layer can be modified
    /// between two batches: no feature is returned twice, and none is skipped
    /// because others were inserted or deleted. A feature that is inserted
    /// after the current position (e.g. by [`insert()`](Self::insert)) is
    /// returned by a later batch, unless the last batch was already returned.
    ///
    /// If the file is damaged so that a batch goes back to features that were
    /// already returned, the iterator returns an error (`SQLITE_CORRUPT`) and
    /// ends. This does not find every damage; see
    /// [Damaged files](crate#damaged-files).
    ///
    /// Example:
    /// ```no_run
    /// use rusqlite_gpkg::Gpkg;
    ///
    /// let gpkg = Gpkg::open_read_only("data/example.gpkg")?;
    /// let layer = gpkg.get_layer("points")?;
    /// for batch in layer.features_batch(100)? {
    ///     let features = batch?;
    ///     for feature in features {
    ///         let _id = feature.id();
    ///         let _geom = feature.geometry()?;
    ///     }
    /// }
    /// # Ok::<(), rusqlite_gpkg::GpkgError>(())
    /// ```
    pub fn features_batch<'a>(&'a self, batch_size: u32) -> Result<GpkgFeatureBatchIterator<'a>> {
        self.reader().features_batch(batch_size)
    }

    /// Call a function for each feature in the layer, without collecting them.
    ///
    /// [`features()`](Self::features) and
    /// [`features_batch()`](Self::features_batch) return features that own
    /// their data, so each feature costs several allocations. This passes a
    /// [`GpkgFeatureRef`] instead, which borrows from the current row of the
    /// query. Nothing is allocated per feature, and a property is only read
    /// when the function asks for it. Use it when each feature is looked at
    /// once, e.g. to convert it, to filter it, or to sum something.
    ///
    /// The features are visited in the same order as `features()` returns
    /// them. If the function returns an error, the iteration stops and the
    /// error is returned. The function returns an error of this crate; if it
    /// needs to return other errors, use
    /// [`try_for_each_feature()`](Self::try_for_each_feature).
    ///
    /// A `GpkgFeatureRef` cannot be kept after the function returns. Copy the
    /// values out of it, or call [`GpkgFeatureRef::to_owned()`] to get a
    /// [`GpkgFeature`].
    ///
    /// ## Do not modify the layer from the function
    ///
    /// The query is still running while the function is called, so a feature
    /// that the function inserts into this layer can be visited as well. A
    /// function that inserts a feature for every feature it visits never
    /// finishes. To modify a layer based on its own features, get them with
    /// [`features()`](Self::features) first, or collect what is needed in the
    /// function and write after this method returns.
    ///
    /// Example:
    /// ```no_run
    /// use rusqlite_gpkg::Gpkg;
    ///
    /// let gpkg = Gpkg::open_read_only("data/example.gpkg")?;
    /// let layer = gpkg.get_layer("points")?;
    /// let mut count = 0;
    /// layer.for_each_feature(|feature| {
    ///     let _id = feature.id();
    ///     let _geom = feature.geometry()?;
    ///     let name: &str = feature.property("name")?.try_into()?;
    ///     if name.starts_with('a') {
    ///         count += 1;
    ///     }
    ///     Ok(())
    /// })?;
    /// # Ok::<(), rusqlite_gpkg::GpkgError>(())
    /// ```
    pub fn for_each_feature<F>(&self, f: F) -> Result<()>
    where
        F: FnMut(GpkgFeatureRef<'_>) -> Result<()>,
    {
        self.try_for_each_feature(f)
    }

    /// Call a function for each feature in the layer, like
    /// [`for_each_feature()`](Self::for_each_feature), but let the function
    /// return an error of its own type.
    ///
    /// The error type must be convertible from [`GpkgError`], so that the
    /// errors of reading the layer can be returned as well. Because the error
    /// type is generic, the closure usually needs a return type annotation.
    ///
    /// As with `for_each_feature()`, the function must not modify the layer:
    /// a feature that it inserts can be visited as well, so the iteration may
    /// never finish.
    ///
    /// Example:
    /// ```no_run
    /// use rusqlite_gpkg::Gpkg;
    /// use std::io::Write;
    ///
    /// let gpkg = Gpkg::open_read_only("data/example.gpkg")?;
    /// let layer = gpkg.get_layer("points")?;
    /// let mut out = std::io::stdout().lock();
    /// layer.try_for_each_feature(|feature| -> Result<(), Box<dyn std::error::Error>> {
    ///     let name: &str = feature.property("name")?.try_into()?;
    ///     writeln!(out, "{}: {name}", feature.id())?;
    ///     Ok(())
    /// })?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn try_for_each_feature<F, E>(&self, f: F) -> std::result::Result<(), E>
    where
        F: FnMut(GpkgFeatureRef<'_>) -> std::result::Result<(), E>,
        E: From<GpkgError>,
    {
        self.reader().try_for_each_feature(f)
    }

    /// Call a function for each feature whose bounding box intersects the
    /// given box, `[min_x, min_y, max_x, max_y]`, without collecting them.
    ///
    /// See [`features_in_bbox()`](Self::features_in_bbox) and
    /// [`for_each_feature()`](Self::for_each_feature).
    ///
    /// Example:
    /// ```no_run
    /// use rusqlite_gpkg::Gpkg;
    ///
    /// let gpkg = Gpkg::open_read_only("data/example.gpkg")?;
    /// let layer = gpkg.get_layer("points")?;
    /// let mut ids = Vec::new();
    /// layer.for_each_feature_in_bbox([139.0, 35.0, 140.0, 36.0], |feature| {
    ///     ids.push(feature.id());
    ///     Ok(())
    /// })?;
    /// # Ok::<(), rusqlite_gpkg::GpkgError>(())
    /// ```
    pub fn for_each_feature_in_bbox<F>(&self, bbox: [f64; 4], f: F) -> Result<()>
    where
        F: FnMut(GpkgFeatureRef<'_>) -> Result<()>,
    {
        self.try_for_each_feature_in_bbox(bbox, f)
    }

    /// Like [`for_each_feature_in_bbox()`](Self::for_each_feature_in_bbox),
    /// but let the function return an error of its own type.
    pub fn try_for_each_feature_in_bbox<F, E>(
        &self,
        bbox: [f64; 4],
        f: F,
    ) -> std::result::Result<(), E>
    where
        F: FnMut(GpkgFeatureRef<'_>) -> std::result::Result<(), E>,
        E: From<GpkgError>,
    {
        self.reader().try_for_each_feature_in_bbox(bbox, f)
    }

    /// Return the position of a property in [`GpkgFeature::properties()`].
    ///
    /// [`GpkgFeature::property()`] and [`GpkgFeature::property_ref()`] hash
    /// the name on every call. A loop over many features can look the position
    /// up once, and use it as an index for each feature.
    ///
    /// This is not for features read with
    /// [`select_columns()`](Self::select_columns), whose properties are only
    /// the selected ones. Use [`GpkgLayerReader::property_index()`] for them.
    ///
    /// This returns `None` if the layer has no property column of that name.
    /// The geometry column and the primary key column are not properties.
    ///
    /// Example:
    /// ```no_run
    /// use rusqlite_gpkg::{Gpkg, GpkgError};
    ///
    /// let gpkg = Gpkg::open_read_only("data/example.gpkg")?;
    /// let layer = gpkg.get_layer("points")?;
    /// let name_idx = layer
    ///     .property_index("name")
    ///     .ok_or_else(|| GpkgError::MissingProperty {
    ///         property: "name".to_string(),
    ///     })?;
    /// for feature in layer.features()? {
    ///     let name: &str = (&feature.properties()[name_idx]).try_into()?;
    ///     println!("{name}");
    /// }
    /// # Ok::<(), GpkgError>(())
    /// ```
    pub fn property_index(&self, name: &str) -> Option<usize> {
        self.property_index_by_name.get(name).copied()
    }

    /// Remove all rows from the layer.
    ///
    /// Example:
    /// ```no_run
    /// use rusqlite_gpkg::Gpkg;
    ///
    /// let gpkg = Gpkg::open("data/example.gpkg")?;
    /// let layer = gpkg.get_layer("points")?;
    /// layer.truncate()?;
    /// # Ok::<(), rusqlite_gpkg::GpkgError>(())
    /// ```
    pub fn truncate(&self) -> Result<usize> {
        self.ensure_writable()?;
        let sql = sql_delete_all(&self.layer_name);
        // Rolled back on drop unless committed.
        let tx = self.contents_state.begin(&self.conn)?;
        let deleted = tx.execute(&sql, [])?;
        self.set_recorded_extent(None)?;
        self.record_change(None)?;
        tx.commit()?;
        Ok(deleted)
    }

    /// Insert a feature with geometry and ordered property values. Returns the ID
    /// of the new feature, e.g. for [`update()`][Self::update].
    ///
    /// The geometry can be an `Option` (see [`MaybeGeometry`]). `None` is written
    /// as a NULL geometry, for which [`GpkgFeature::geometry()`] returns
    /// [`GpkgError::NullGeometryValue`].
    ///
    /// The geometry must be of the type and the dimension that the layer declares.
    /// Otherwise, this returns [`GpkgError::GeometryTypeMismatch`] or
    /// [`GpkgError::GeometryDimensionMismatch`]. A layer of
    /// [`GeometryTypeSpec::Any`] or [`GeometryTypeSpec::Other`] accepts any type, and
    /// one whose Z or M is optional (see [`DimensionSpec::from_zm()`]) accepts
    /// geometries with and without it.
    ///
    /// SQLite assigns the ID of the feature if the primary key is declared as
    /// `INTEGER PRIMARY KEY`. For any other key, the ID is its default value. If
    /// that is not an integer, this returns [`GpkgError::NonIntegerPrimaryKey`]
    /// and inserts nothing. If there is none, this returns
    /// [`GpkgError::PrimaryKeyNotAssigned`].
    ///
    /// If SQLite skips the row, because of a constraint with `ON CONFLICT IGNORE`
    /// or a trigger with `RAISE(IGNORE)`, there is no ID to return, so this
    /// returns an error ([`GpkgError::Sql`]).
    ///
    /// This also updates `last_change` and the extent of the layer in
    /// `gpkg_contents`. If the layer has features but no extent there (e.g. one
    /// written by version 0.0.8 or older of this crate), the first call reads
    /// every geometry of the layer to compute it.
    ///
    /// Example:
    /// ```no_run
    /// use geo_types::Point;
    /// use rusqlite_gpkg::{Gpkg, params};
    ///
    /// let gpkg = Gpkg::open("data/example.gpkg")?;
    /// let layer = gpkg.get_layer("points")?;
    ///
    /// let id = layer.insert(Point::new(1.0, 2.0), params!["alpha", 1])?;
    /// layer.update(Point::new(1.0, 2.5), params!["alpha", 1], id)?;
    ///
    /// // Some of the geometries are missing.
    /// for geometry in [Some(Point::new(3.0, 4.0)), None] {
    ///     layer.insert(geometry, params!["beta", 2])?;
    /// }
    ///
    /// // `None` alone needs a type. Any type of geometry will do.
    /// layer.insert(None::<Point>, params!["gamma", 3])?;
    /// # Ok::<(), rusqlite_gpkg::GpkgError>(())
    /// ```
    pub fn insert<'p, G, P, Kind>(&self, geometry: G, properties: P) -> Result<i64>
    where
        G: MaybeGeometry<Kind>,
        P: IntoIterator<Item = &'p Value>,
    {
        let properties: Vec<&Value> = properties.into_iter().collect();
        let expected = self.property_columns.len();
        let got = properties.len();
        if expected != got {
            return Err(GpkgError::InvalidPropertyCount { expected, got });
        }

        let geom = self.geom_from_geometry(geometry.into_option())?;
        if !self.insert_statement.assigns_primary_key() {
            return Err(GpkgError::PrimaryKeyNotAssigned {
                table_name: self.layer_name.clone(),
                column: self.primary_key.name.clone(),
            });
        }
        let (params, bounds) = feature_params(geom, properties, None);
        self.insert_and_record(params, bounds)
    }

    /// Update the feature with the given ID with geometry and ordered property
    /// values. Returns whether the feature existed.
    ///
    /// The geometry can be an `Option`, as in [`insert()`][Self::insert]. `None`
    /// sets the geometry to NULL; it does not keep the current one. As in `insert()`,
    /// the type and the dimension of the geometry must be the ones of the layer.
    ///
    /// This also applies to a geometry that is already in the layer. A file written
    /// by another tool can have a feature whose geometry doesn't match the layer. To
    /// change only the properties of such a feature, use SQL, because this method
    /// always writes the geometry as well.
    ///
    /// Example:
    /// ```no_run
    /// use geo_types::Point;
    /// use rusqlite_gpkg::{Gpkg, params};
    ///
    /// let gpkg = Gpkg::open("data/example.gpkg")?;
    /// let layer = gpkg.get_layer("points")?;
    /// if !layer.update(Point::new(3.0, 4.0), params!["beta", false], 1)? {
    ///     println!("no such feature");
    /// }
    /// # Ok::<(), rusqlite_gpkg::GpkgError>(())
    /// ```
    pub fn update<'p, G, P, Kind>(&self, geometry: G, properties: P, id: i64) -> Result<bool>
    where
        G: MaybeGeometry<Kind>,
        P: IntoIterator<Item = &'p Value>,
    {
        let properties: Vec<&Value> = properties.into_iter().collect();
        let expected = self.property_columns.len();
        let got = properties.len();
        if expected != got {
            return Err(GpkgError::InvalidPropertyCount { expected, got });
        }

        let geom = self.geom_from_geometry(geometry.into_option())?;
        let (params, bounds) = feature_params(geom, properties, Some(id));
        Ok(self.execute_and_record(&self.update_sql, params, bounds)? > 0)
    }

    /// Delete the feature with the given ID. Returns whether the feature
    /// existed.
    ///
    /// This also updates `last_change` of the layer in `gpkg_contents`, but
    /// doesn't shrink the extent there (see [`extent()`](Self::extent)). To
    /// delete all the features, use [`truncate()`](Self::truncate).
    ///
    /// Example:
    /// ```no_run
    /// use rusqlite_gpkg::Gpkg;
    ///
    /// let gpkg = Gpkg::open("data/example.gpkg")?;
    /// let layer = gpkg.get_layer("points")?;
    /// if !layer.delete(1)? {
    ///     println!("no such feature");
    /// }
    /// # Ok::<(), rusqlite_gpkg::GpkgError>(())
    /// ```
    pub fn delete(&self, id: i64) -> Result<bool> {
        self.ensure_writable()?;
        let sql = sql_delete_row(&self.layer_name, &self.primary_key.name);
        Ok(self.execute_and_record(&sql, [id], None)? > 0)
    }

    /// Run `f` with the maintenance of the spatial index put off until `f`
    /// returns, and return what `f` returns. Use this to write many features.
    ///
    /// Normally, every insertion, update, and deletion updates the R-tree
    /// spatial index of the layer, which takes much of the time of writing a
    /// feature. Within `bulk_write()`, the index is left alone while `f` runs.
    /// It is then rebuilt from the features of the layer all at once, which is
    /// faster for many features, and makes an index that is more compact and
    /// faster to query. After that, changes update the index as usual. The
    /// extent of the layer and `last_change` in `gpkg_contents` are put off and
    /// updated in the same way.
    ///
    /// All of this is in one transaction: if `f` returns an error (or panics),
    /// or if the rebuild fails, everything is rolled back. This alone makes
    /// writes to a file much faster than separate calls of
    /// [`insert()`][Self::insert], each of which is committed on its own.
    ///
    /// Notes:
    ///
    /// - While `f` runs, the index does not reflect the changes that `f` has
    ///   made, and the triggers that maintain it are absent. So, call
    ///   [`Gpkg::to_bytes()`][crate::Gpkg::to_bytes] after `bulk_write()`, not
    ///   in `f`.
    /// - The rebuild covers every feature of the layer, not only the ones `f`
    ///   wrote, and holds about 45 bytes of memory per feature. For a few
    ///   changes to a large layer, the usual methods are faster.
    /// - If the layer was empty and `f` only inserts features into it, the
    ///   bounding boxes for the index are collected during the insertions, so
    ///   24 bytes per feature are already held while `f` runs. Otherwise, the
    ///   rebuild reads every geometry of the layer again. This is also the case
    ///   if `f` changes another table or layer, or if some of its changes are
    ///   rolled back.
    /// - On a layer without a spatial index (e.g. one created by another
    ///   tool without it), only the transaction and the update of
    ///   `gpkg_contents` at the end remain.
    /// - Return database errors from `f` instead of ignoring them. After some
    ///   errors, such as a full disk, SQLite rolls back the whole transaction
    ///   by itself, and the later writes in `f` are committed one by one.
    ///   `bulk_write()` then returns [`GpkgError::TransactionRolledBack`].
    /// - If `bulk_write()` is rolled back, don't reuse the layers or the tables
    ///   that `f` created, or an Arrow writer whose first batch `f` wrote: the
    ///   table no longer exists.
    ///
    /// Example:
    /// ```no_run
    /// use geo_types::Point;
    /// use rusqlite_gpkg::{Gpkg, params};
    ///
    /// let gpkg = Gpkg::open("data/example.gpkg")?;
    /// let layer = gpkg.get_layer("points")?;
    ///
    /// layer.bulk_write(|| {
    ///     for i in 0..100_000 {
    ///         layer.insert(Point::new(i as f64, 0.0), params![format!("point {i}")])?;
    ///     }
    ///     Ok(())
    /// })?;
    /// # Ok::<(), rusqlite_gpkg::GpkgError>(())
    /// ```
    pub fn bulk_write<T, F>(&self, f: F) -> Result<T>
    where
        F: FnOnce() -> Result<T>,
    {
        self.ensure_writable()?;
        // Rolled back on drop unless committed.
        let tx = self.contents_state.begin(&self.conn)?;
        let trigger_sqls = drop_rtree_triggers(&tx, &self.layer_name, &self.geometry_column)?;

        // `None` if this is nested in another `bulk_write()` of the layer, which
        // then does the rest.
        let deferral = self.contents_state.defer(&self.layer_name);
        let has_index = !trigger_sqls.is_empty();
        if has_index && let Some(deferral) = &deferral {
            deferral.collect_rows(CollectedRows::begin(&tx, self)?);
        }

        let value = f()?;
        // This also drops the insert statement that was kept for `f`.
        let mut deferred_changes = deferral.map(Deferral::finish);

        // If SQLite has rolled back the transaction by itself, the triggers are
        // already back, and the rebuild would be committed step by step.
        if tx.is_autocommit() {
            return Err(GpkgError::TransactionRolledBack);
        }
        if has_index {
            // The rebuild sets the exact extent, so the bounds are not needed
            // after that.
            let changes = deferred_changes.as_mut().map(std::mem::take);
            let entries = match changes {
                Some(changes) => changes.into_complete_entries(&tx, self)?,
                None => None,
            };
            self.rebuild_index(&tx, entries)?;
            for sql in &trigger_sqls {
                tx.execute_batch(sql)?;
            }
        }
        if let Some(changes) = deferred_changes {
            self.record_change(changes.bounds)?;
        }
        tx.commit()?;
        Ok(value)
    }

    /// Rebuild the R-tree spatial index from the features of the layer.
    ///
    /// The index is normally kept up to date by itself. This is for a layer
    /// that was changed in a way that bypassed it, or for making the index
    /// compact again after many changes: the rebuilt index is packed, which
    /// makes it smaller and faster to query. [`bulk_write()`][Self::bulk_write]
    /// does this for you.
    ///
    /// This also sets the extent of the layer in `gpkg_contents` to the
    /// bounding box of the features, without infinite coordinates.
    ///
    /// The rebuild is one transaction and needs about 45 bytes of memory per
    /// feature. It fails with [`GpkgError::MissingSpatialIndex`] if the layer
    /// has no spatial index.
    ///
    /// Example:
    /// ```no_run
    /// use rusqlite_gpkg::Gpkg;
    ///
    /// let gpkg = Gpkg::open("data/example.gpkg")?;
    /// let layer = gpkg.get_layer("points")?;
    /// layer.rebuild_spatial_index()?;
    /// # Ok::<(), rusqlite_gpkg::GpkgError>(())
    /// ```
    pub fn rebuild_spatial_index(&self) -> Result<()> {
        self.ensure_writable()?;
        let tx = Transaction::begin(&self.conn)?;
        if !has_rtree(&tx, &self.layer_name, &self.geometry_column)? {
            return Err(GpkgError::MissingSpatialIndex {
                layer_name: self.layer_name.clone(),
            });
        }
        self.rebuild_index(&tx, None)?;
        tx.commit()
    }

    /// Rebuild the R-tree, and set the extent. If the entries of the R-tree and
    /// the extent are not given, read all the features for them.
    fn rebuild_index(
        &self,
        tx: &Transaction<'_>,
        entries_and_extent: Option<(Vec<Cell>, Option<Bounds>)>,
    ) -> Result<()> {
        let (entries, extent) = match entries_and_extent {
            Some(entries_and_extent) => entries_and_extent,
            None => read_rtree_entries(
                tx,
                &self.layer_name,
                &self.geometry_column,
                &self.primary_key.name,
            )?,
        };
        rebuild_rtree(tx, &self.layer_name, &self.geometry_column, entries)?;
        self.set_recorded_extent(extent)
    }

    fn ensure_writable(&self) -> Result<()> {
        if self.is_read_only {
            return Err(GpkgError::ReadOnly);
        }
        Ok(())
    }

    pub(crate) fn build_insert_sql(
        layer_name: &str,
        geometry_column: &str,
        property_columns: &[ColumnSpec],
    ) -> String {
        sql_insert_row(
            layer_name,
            Self::column_names(geometry_column, property_columns),
        )
    }

    pub(crate) fn build_update_sql(
        layer_name: &str,
        geometry_column: &str,
        primary_key_column: &str,
        property_columns: &[ColumnSpec],
    ) -> String {
        sql_update_row(
            layer_name,
            Self::column_names(geometry_column, property_columns),
            primary_key_column,
        )
    }

    /// The geometry column followed by the property columns, in the order of
    /// the parameters of the insert and update statements.
    fn column_names<'a>(
        geometry_column: &'a str,
        property_columns: &'a [ColumnSpec],
    ) -> impl Iterator<Item = &'a str> {
        std::iter::once(geometry_column)
            .chain(property_columns.iter().map(|spec| spec.name.as_str()))
    }

    /// Encode the geometry. `None` is a NULL geometry.
    fn geom_from_geometry<G>(&self, geometry: Option<G>) -> Result<Option<EncodedGeometry>>
    where
        G: GeometryTrait<T = f64>,
    {
        self.ensure_writable()?;

        geometry
            .map(|geometry| {
                self.check_geometry(&geometry)?;
                geometry_to_gpkg_geometry(&geometry, self.srs_id)
            })
            .transpose()
    }

    /// Check that the layer allows the type and the dimension of the geometry.
    ///
    /// This doesn't visit the coordinates, so the cost doesn't depend on the size
    /// of the geometry.
    fn check_geometry<G>(&self, geometry: &G) -> Result<()>
    where
        G: GeometryTrait<T = f64>,
    {
        let actual = encoded_geometry_type(geometry);
        if let GeometryTypeSpec::Only(expected) = self.geometry_type
            && expected != actual
        {
            return Err(GpkgError::GeometryTypeMismatch { expected, actual });
        }

        let actual = Dimension::try_from(geometry.dim())?;
        if self.geometry_dimension.allows(actual) {
            return Ok(());
        }
        // `ArrowGpkgWriter` may have made Z or M optional since this layer was opened.
        let expected = self.recorded_dimension()?;
        if expected.allows(actual) {
            return Ok(());
        }
        Err(GpkgError::GeometryDimensionMismatch { expected, actual })
    }

    /// The dimension currently in `gpkg_geometry_columns`.
    ///
    /// This is not kept in the layer, because the change that it reflects can
    /// still be rolled back.
    fn recorded_dimension(&self) -> Result<DimensionSpec> {
        let (z, m) = self
            .conn
            .prepare_cached(SQL_SELECT_GEOMETRY_COLUMN_META)?
            .query_one([&self.layer_name], |row| Ok((row.get("z")?, row.get("m")?)))?;
        DimensionSpec::from_zm(z, m)
    }
}

/// The parameters of the insert and update statements, and the bounds of the
/// geometry.
fn feature_params(
    geom: Option<EncodedGeometry>,
    properties: Vec<&Value>,
    id: Option<i64>,
) -> (impl rusqlite::Params, Option<Bounds>) {
    let (geom, bounds) = match geom {
        Some(geom) => (Value::Geometry(geom.blob), geom.bounds),
        None => (Value::Null, None),
    };
    (params_from_row(Some(geom), properties, id), bounds)
}

#[cfg(test)]
pub(super) mod tests {
    use crate::GpkgError;
    use crate::Result;
    use crate::Value;
    use crate::conversions::geometry_type_to_str;
    use crate::gpkg::{Gpkg, GpkgLayer};
    use crate::params;
    use crate::rtree::tests::TABLE_READS;
    use crate::types::{ColumnSpec, ColumnType, DimensionSpec, GeometryTypeSpec};
    use geo_traits::GeometryTrait;
    use geo_types::{
        Geometry, GeometryCollection, LineString, MultiLineString, MultiPoint, MultiPolygon, Point,
        Polygon,
    };
    use std::rc::Rc;
    use std::str::FromStr;
    use wkb::reader::{Dimension, GeometryType, Wkb};
    use wkt::Wkt;

    fn generated_gpkg_path() -> &'static str {
        "src/test/test_generated.gpkg"
    }

    #[test]
    fn accessors_describe_the_layer() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let columns = ["name", "note"].map(|name| ColumnSpec {
            name: name.to_string(),
            column_type: ColumnType::Varchar,
        });
        let created = gpkg.create_layer(
            "points",
            "the_geom",
            GeometryType::Point,
            DimensionSpec::xyz(),
            -1,
            &columns,
        )?;

        for layer in [created, gpkg.get_layer("points")?] {
            assert_eq!(layer.layer_name(), "points");
            assert_eq!(layer.geometry_column(), "the_geom");
            assert_eq!(layer.primary_key_column(), "fid");
            assert_eq!(
                layer.geometry_type(),
                GeometryTypeSpec::Only(GeometryType::Point)
            );
            assert_eq!(layer.geometry_dimension(), DimensionSpec::xyz());
            assert_eq!(layer.srs_id(), -1);
            let names: Vec<_> = layer.property_columns().iter().map(|c| &c.name).collect();
            assert_eq!(names, ["name", "note"]);
        }

        Ok(())
    }

    fn gpkg_blob_from_geometry<G: GeometryTrait<T = f64>>(
        geometry: G,
        srs_id: i32,
    ) -> Result<Vec<u8>> {
        let mut buf = Vec::new();
        wkb::writer::write_geometry(&mut buf, &geometry, &Default::default())?;
        let wkb = Wkb::try_new(&buf)?;
        Ok(crate::gpkg::feature::wkb_to_gpkg_geometry(wkb, srs_id)?.blob)
    }

    fn assert_geometry_roundtrip<G: GeometryTrait<T = f64> + Clone>(
        gpkg: &Gpkg,
        layer_name: &str,
        geometry_type: GeometryType,
        geometry_dimension: DimensionSpec,
        geometry: G,
    ) -> Result<()> {
        let columns: Vec<ColumnSpec> = Vec::new();
        let layer = gpkg.create_layer(
            layer_name,
            "geom",
            geometry_type,
            geometry_dimension,
            4326,
            &columns,
        )?;

        let expected_blob = gpkg_blob_from_geometry(geometry.clone(), 4326)?;
        let mut expected_wkb_bytes = Vec::new();
        wkb::writer::write_geometry(&mut expected_wkb_bytes, &geometry, &Default::default())?;
        let expected_wkb = Wkb::try_new(&expected_wkb_bytes)?;

        layer.insert(geometry, std::iter::empty::<&Value>())?;

        let geom_blob: Vec<u8> = layer.conn.query_row(
            &format!(r#"SELECT "geom" FROM "{}""#, layer_name),
            [],
            |row| row.get(0),
        )?;
        assert_eq!(geom_blob, expected_blob);

        let features = layer.features()?;
        let feature = features.first().expect("inserted feature");
        let geom = feature.geometry()?;
        assert_eq!(geom.geometry_type(), geometry_type);
        assert_eq!(geom.dimension(), geometry_dimension.try_into()?);
        assert_eq!(geom.buf(), expected_wkb.buf());

        Ok(())
    }

    #[test]
    fn reads_generated_layers_and_counts() -> Result<()> {
        let gpkg = Gpkg::open_read_only(generated_gpkg_path())?;
        let mut layers = gpkg.list_layers()?;
        layers.sort();
        assert_eq!(layers, vec!["lines", "points", "polygons"]);

        let points = gpkg.get_layer("points")?;
        let lines = gpkg.get_layer("lines")?;
        let polygons = gpkg.get_layer("polygons")?;

        assert_eq!(points.features()?.len(), 5);
        assert_eq!(lines.features()?.len(), 3);
        assert_eq!(polygons.features()?.len(), 2);

        Ok(())
    }

    #[test]
    fn reads_geometry_and_properties_from_points() -> Result<()> {
        let gpkg = Gpkg::open_read_only(generated_gpkg_path())?;
        let layer = gpkg.get_layer("points")?;
        let features = layer.features()?;
        let feature = features.first().expect("first feature");

        let geom = feature.geometry()?;
        assert_eq!(geom.geometry_type(), GeometryType::Point);

        assert_eq!(feature.id(), 1);
        let name: String = feature
            .property("name")
            .ok_or_else(|| GpkgError::MissingProperty {
                property: "name".to_string(),
            })?
            .try_into()?;
        assert_eq!(name, "alpha");

        let active: bool = feature
            .property("active")
            .ok_or_else(|| GpkgError::MissingProperty {
                property: "active".to_string(),
            })?
            .try_into()?;
        assert!(active);

        let note = feature
            .property("note")
            .ok_or_else(|| GpkgError::MissingProperty {
                property: "note".to_string(),
            })?;
        assert_eq!(note, Value::Text("first".to_string()));

        Ok(())
    }

    #[test]
    fn creates_layer_metadata() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let columns = vec![
            ColumnSpec {
                name: "name".to_string(),
                column_type: ColumnType::Varchar,
            },
            ColumnSpec {
                name: "value".to_string(),
                column_type: ColumnType::Integer,
            },
        ];

        gpkg.create_layer(
            "points",
            "geom",
            GeometryType::Point,
            DimensionSpec::xy(),
            4326,
            &columns,
        )?;

        let (geometry_type_name, srs_id, z, m): (String, u32, i8, i8) =
            gpkg.conn.query_row(
                "SELECT geometry_type_name, srs_id, z, m FROM gpkg_geometry_columns WHERE table_name = 'points'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )?;

        assert_eq!(
            Some(geometry_type_name.as_str()),
            geometry_type_to_str(GeometryType::Point.into())
        );
        assert_eq!(srs_id, 4326);
        assert_eq!(z, 0);
        assert_eq!(m, 0);

        Ok(())
    }

    #[test]
    fn inserts_and_updates_by_primary_key() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let columns = vec![
            ColumnSpec {
                name: "name".to_string(),
                column_type: ColumnType::Varchar,
            },
            ColumnSpec {
                name: "value".to_string(),
                column_type: ColumnType::Integer,
            },
        ];

        let layer = gpkg.create_layer(
            "points",
            "geom",
            GeometryType::Point,
            DimensionSpec::xy(),
            4326,
            &columns,
        )?;

        let point_a = Point::new(1.0, 2.0);
        let name_a = "alpha".to_string();
        let value_a = 7_i64;
        let id = layer.insert(point_a, params![name_a, value_a])?;

        let point_b = Point::new(4.0, 5.0);
        let name_b = "beta".to_string();
        let value_b = 9_i64;
        assert!(layer.update(point_b, params![name_b, value_b], id)?);

        let (geom_blob, name, value): (Vec<u8>, String, i64) = layer.conn.query_row(
            "SELECT geom, name, value FROM points WHERE fid = ?1",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )?;

        let expected_geom = gpkg_blob_from_geometry(Point::new(4.0, 5.0), 4326)?;
        assert_eq!(geom_blob, expected_geom);
        assert_eq!(name, "beta");
        assert_eq!(value, 9);

        Ok(())
    }

    #[test]
    fn inserts_and_updates_optional_geometry() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_layer_of_any_geometry(&gpkg, "layer")?;
        // `None` for a NULL geometry
        let blobs = || -> Result<Vec<Option<Vec<u8>>>> {
            let features = layer.features()?;
            Ok(features.into_iter().map(|f| f.geometry).collect())
        };
        let blob = |point: Point| gpkg_blob_from_geometry(point, 4326).map(Some);

        let a = Point::new(1.0, 2.0);
        let b = Point::new(3.0, 4.0);
        let geometries: Vec<Option<Geometry>> = vec![None, Some(a.into())];
        for geometry in &geometries {
            layer.insert(geometry.as_ref(), params![])?;
        }
        layer.insert(Some(b), params![])?;
        assert_eq!(blobs()?, [None, blob(a)?, blob(b)?]);
        assert!(matches!(
            layer.features()?[0].geometry(),
            Err(GpkgError::NullGeometryValue)
        ));
        assert_eq!(
            rtree_rows(&layer)?,
            [(2, 1.0, 1.0, 2.0, 2.0), (3, 3.0, 3.0, 4.0, 4.0)]
        );

        // The spatial index follows the updates from and to NULL.
        layer.update(Some(b), params![], 1)?;
        layer.update(None::<Point>, params![], 2)?;
        // A reference to a geometry is accepted as well.
        #[allow(clippy::needless_borrows_for_generic_args)]
        layer.update(&a, params![], 3)?;
        assert_eq!(blobs()?, [blob(b)?, None, blob(a)?]);
        let indexed = [(1, 3.0, 3.0, 4.0, 4.0), (3, 1.0, 1.0, 2.0, 2.0)];
        assert_eq!(rtree_rows(&layer)?, indexed);

        // The bulk build of the index skips NULL.
        layer.bulk_write(|| layer.insert(None::<Point>, params![]))?;
        assert_eq!(blobs()?, [blob(b)?, None, blob(a)?, None]);
        assert_eq!(rtree_rows(&layer)?, indexed);
        assert_eq!(rtreecheck(&layer)?, "ok");
        Ok(())
    }

    #[test]
    fn null_geometry_is_rejected_on_read_only() -> Result<()> {
        let gpkg = Gpkg::open_read_only(generated_gpkg_path())?;
        let layer = gpkg.get_layer("points")?;
        let properties = vec![Value::Null; layer.property_columns.len()];
        let result = layer.insert(None::<Point>, &properties);
        assert!(matches!(result, Err(GpkgError::ReadOnly)));
        let result = layer.update(None::<Point>, &properties, 1);
        assert!(matches!(result, Err(GpkgError::ReadOnly)));
        Ok(())
    }

    #[test]
    fn roundtrips_all_geometry_types() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;

        let line = LineString::from(vec![(0.0, 0.0), (1.5, 1.0), (2.0, 0.5)]);
        let line_b = LineString::from(vec![(-1.0, -1.0), (-2.0, -3.0)]);
        let exterior = LineString::from(vec![
            (0.0, 0.0),
            (3.0, 0.0),
            (3.0, 3.0),
            (0.0, 3.0),
            (0.0, 0.0),
        ]);
        let polygon = Polygon::new(exterior, vec![]);
        let polygon_b = Polygon::new(
            LineString::from(vec![
                (10.0, 10.0),
                (12.0, 10.0),
                (12.0, 12.0),
                (10.0, 12.0),
                (10.0, 10.0),
            ]),
            vec![],
        );

        assert_geometry_roundtrip(
            &gpkg,
            "rt_points",
            GeometryType::Point,
            DimensionSpec::xy(),
            Point::new(1.0, 2.0),
        )?;
        assert_geometry_roundtrip(
            &gpkg,
            "rt_lines",
            GeometryType::LineString,
            DimensionSpec::xy(),
            line.clone(),
        )?;
        assert_geometry_roundtrip(
            &gpkg,
            "rt_polygons",
            GeometryType::Polygon,
            DimensionSpec::xy(),
            polygon.clone(),
        )?;
        assert_geometry_roundtrip(
            &gpkg,
            "rt_multi_points",
            GeometryType::MultiPoint,
            DimensionSpec::xy(),
            MultiPoint::from(vec![Point::new(1.0, 1.0), Point::new(2.0, 2.0)]),
        )?;
        assert_geometry_roundtrip(
            &gpkg,
            "rt_multi_lines",
            GeometryType::MultiLineString,
            DimensionSpec::xy(),
            MultiLineString::new(vec![line.clone(), line_b]),
        )?;
        assert_geometry_roundtrip(
            &gpkg,
            "rt_multi_polygons",
            GeometryType::MultiPolygon,
            DimensionSpec::xy(),
            MultiPolygon::new(vec![polygon.clone(), polygon_b]),
        )?;
        assert_geometry_roundtrip(
            &gpkg,
            "rt_geometry_collections",
            GeometryType::GeometryCollection,
            DimensionSpec::xy(),
            GeometryCollection::from(vec![
                Geometry::Point(Point::new(-1.0, -2.0)),
                Geometry::LineString(line),
                Geometry::Polygon(polygon),
            ]),
        )?;

        Ok(())
    }

    #[test]
    fn roundtrips_z_and_m_dimensions() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;

        let point_z = Wkt::from_str("POINT Z (1 2 3)")
            .map_err(|err| GpkgError::UnsupportedGeometryType(err.to_string()))?;
        let line_m = Wkt::from_str("LINESTRING M (0 0 5, 1 1 6)")
            .map_err(|err| GpkgError::UnsupportedGeometryType(err.to_string()))?;
        let polygon_zm = Wkt::from_str("POLYGON ZM ((0 0 1 10, 2 0 2 11, 2 2 3 12, 0 0 1 10))")
            .map_err(|err| GpkgError::UnsupportedGeometryType(err.to_string()))?;

        assert_geometry_roundtrip(
            &gpkg,
            "rt_point_z",
            GeometryType::Point,
            DimensionSpec::xyz(),
            point_z,
        )?;
        assert_geometry_roundtrip(
            &gpkg,
            "rt_linestring_m",
            GeometryType::LineString,
            DimensionSpec::xym(),
            line_m,
        )?;
        assert_geometry_roundtrip(
            &gpkg,
            "rt_polygon_zm",
            GeometryType::Polygon,
            DimensionSpec::xyzm(),
            polygon_zm,
        )?;

        Ok(())
    }

    #[test]
    fn rejects_geometry_of_another_type() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let geometries: Vec<(GeometryType, Geometry)> = vec![
            (GeometryType::Point, Point::new(0.0, 1.0).into()),
            (
                GeometryType::LineString,
                geo_types::Line::new((0.0, 0.0), (1.0, 1.0)).into(),
            ),
            (
                GeometryType::LineString,
                LineString::from(vec![(0.0, 0.0), (1.0, 1.0)]).into(),
            ),
            (
                GeometryType::Polygon,
                geo_types::Triangle::from([(0.0, 0.0), (1.0, 0.0), (1.0, 1.0)]).into(),
            ),
            (
                GeometryType::Polygon,
                Polygon::new(LineString::new(vec![]), vec![]).into(),
            ),
            (
                GeometryType::MultiPoint,
                MultiPoint::from(vec![(0.0, 1.0)]).into(),
            ),
            (
                GeometryType::MultiLineString,
                MultiLineString::new(vec![]).into(),
            ),
            (GeometryType::MultiPolygon, MultiPolygon::new(vec![]).into()),
            (
                GeometryType::GeometryCollection,
                Geometry::GeometryCollection(GeometryCollection::default()),
            ),
        ];

        let any = create_layer_of_any_geometry(&gpkg, "any")?;
        for (i, (declared, valid)) in geometries.iter().enumerate() {
            any.insert(valid, params![])?;

            let name = format!("layer_{i}");
            gpkg.create_layer(&name, "geom", *declared, DimensionSpec::xy(), 4326, &[])?;
            // The type is also known when the layer is opened again.
            let layer = gpkg.get_layer(&name)?;
            layer.insert(valid, params![])?;
            let id = layer.features()?[0].id();

            for (other, geometry) in &geometries {
                let inserted = layer.insert(geometry, params![]).map(|_| ());
                let updated = layer.update(geometry, params![], id).map(|_| ());
                if other == declared {
                    inserted?;
                    updated?;
                    continue;
                }
                for result in [inserted, updated] {
                    assert!(
                        matches!(
                            result,
                            Err(GpkgError::GeometryTypeMismatch { expected, actual })
                                if expected == *declared && actual == *other
                        ),
                        "{other:?} in a layer of {declared:?}: {result:?}"
                    );
                }
            }
            // Nothing of another type was written.
            for feature in layer.features()? {
                assert_eq!(feature.geometry()?.geometry_type(), *declared);
            }
            // NULL has no type.
            layer.insert(None::<Point>, params![])?;
        }
        Ok(())
    }

    #[test]
    fn rejects_geometry_of_another_dimension() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let geometries = [
            ("POINT (1 2)", false, false),
            ("POINT Z (1 2 3)", true, false),
            ("POINT M (1 2 4)", false, true),
            ("POINT ZM (1 2 3 4)", true, true),
        ];
        // 0: prohibited, 1: mandatory, 2: optional
        let is_allowed = |requirement: i8, has_value: bool| match requirement {
            0 => !has_value,
            1 => has_value,
            _ => true,
        };

        for z in 0..=2 {
            for m in 0..=2 {
                let spec = DimensionSpec::from_zm(z, m)?;
                let layer = gpkg.create_layer(
                    &format!("z{z}_m{m}"),
                    "geom",
                    GeometryType::Point,
                    spec,
                    4326,
                    &[],
                )?;
                layer.insert(None::<Point>, params![])?;
                for (wkt, has_z, has_m) in geometries {
                    let geometry = Wkt::<f64>::from_str(wkt).unwrap();
                    for result in [
                        layer.insert(&geometry, params![]).map(|_| ()),
                        layer.update(&geometry, params![], 1).map(|_| ()),
                    ] {
                        if is_allowed(z, has_z) && is_allowed(m, has_m) {
                            result?;
                        } else {
                            assert!(
                                matches!(
                                    result,
                                    Err(GpkgError::GeometryDimensionMismatch { expected, .. })
                                        if expected == spec
                                ),
                                "{wkt} in a layer of z={z}, m={m}: {result:?}"
                            );
                        }
                    }
                }
            }
        }

        Ok(())
    }

    #[test]
    fn reads_mixed_dimensions_from_layer_with_optional_z() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let columns: Vec<ColumnSpec> = Vec::new();
        gpkg.create_layer(
            "mixed",
            "geom",
            GeometryType::Point,
            DimensionSpec::from_zm(2, 0)?,
            4326,
            &columns,
        )?;

        // Reopen the layer so that the dimension is read from the metadata.
        let layer = gpkg.get_layer("mixed")?;
        assert_eq!(layer.geometry_dimension.to_zm(), (2, 0));

        let point_z = Wkt::<f64>::from_str("POINT Z (1 2 3)")
            .map_err(|err| GpkgError::UnsupportedGeometryType(err.to_string()))?;
        layer.insert(Point::new(1.0, 2.0), params![])?;
        layer.insert(point_z, params![])?;

        let dimensions = layer
            .features()?
            .iter()
            .map(|feature| Ok(feature.geometry()?.dimension()))
            .collect::<Result<Vec<_>>>()?;
        assert_eq!(dimensions, vec![Dimension::Xy, Dimension::Xyz]);

        Ok(())
    }

    #[test]
    fn rejects_invalid_z_flag() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let columns: Vec<ColumnSpec> = Vec::new();
        let layer = gpkg.create_layer(
            "invalid_z",
            "geom",
            GeometryType::Point,
            DimensionSpec::xy(),
            4326,
            &columns,
        )?;
        layer.conn.execute(
            "UPDATE gpkg_geometry_columns SET z = 3 WHERE table_name = 'invalid_z'",
            [],
        )?;

        let result = gpkg.get_layer("invalid_z");
        assert!(matches!(
            result,
            Err(GpkgError::InvalidAxisRequirement { value: 3 })
        ));

        Ok(())
    }

    #[test]
    fn rtree_updates_on_insert_update_delete() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let columns: Vec<ColumnSpec> = Vec::new();
        let layer = gpkg.create_layer(
            "rtree_points",
            "geom",
            GeometryType::Point,
            DimensionSpec::xy(),
            4326,
            &columns,
        )?;

        let point_a = Point::new(1.5, -2.0);
        let id = layer.insert(point_a, std::iter::empty::<&Value>())?;

        let (minx, maxx, miny, maxy): (f64, f64, f64, f64) = layer.conn.query_row(
            "SELECT minx, maxx, miny, maxy FROM rtree_rtree_points_geom WHERE id = ?1",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )?;
        assert_eq!(minx, 1.5);
        assert_eq!(maxx, 1.5);
        assert_eq!(miny, -2.0);
        assert_eq!(maxy, -2.0);

        let point_b = Point::new(-4.0, 6.25);
        layer.update(point_b, std::iter::empty::<&Value>(), id)?;
        let (minx, maxx, miny, maxy): (f64, f64, f64, f64) = layer.conn.query_row(
            "SELECT minx, maxx, miny, maxy FROM rtree_rtree_points_geom WHERE id = ?1",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )?;
        assert_eq!(minx, -4.0);
        assert_eq!(maxx, -4.0);
        assert_eq!(miny, 6.25);
        assert_eq!(maxy, 6.25);

        layer.truncate()?;
        let count: i64 =
            layer
                .conn
                .query_row("SELECT COUNT(*) FROM rtree_rtree_points_geom", [], |row| {
                    row.get(0)
                })?;
        assert_eq!(count, 0);

        Ok(())
    }

    #[test]
    fn truncates_rows() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let columns = vec![ColumnSpec {
            name: "name".to_string(),
            column_type: ColumnType::Varchar,
        }];

        let layer = gpkg.create_layer(
            "points",
            "geom",
            GeometryType::Point,
            DimensionSpec::xy(),
            4326,
            &columns,
        )?;

        let value_a = "a".to_string();
        let value_b = "b".to_string();
        layer.insert(Point::new(0.0, 0.0), params![value_a])?;
        layer.insert(Point::new(1.0, 1.0), params![value_b])?;

        let deleted = layer.truncate()?;
        assert_eq!(deleted, 2);

        let count: i64 = layer
            .conn
            .query_row("SELECT COUNT(*) FROM points", [], |row| row.get(0))?;
        assert_eq!(count, 0);

        Ok(())
    }

    #[test]
    fn roundtrips_date_and_datetime_columns() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let columns = vec![
            ColumnSpec {
                name: "created_date".to_string(),
                column_type: ColumnType::Date,
            },
            ColumnSpec {
                name: "updated_at".to_string(),
                column_type: ColumnType::Datetime,
            },
        ];

        let layer = gpkg.create_layer(
            "dated_points",
            "geom",
            GeometryType::Point,
            DimensionSpec::xy(),
            4326,
            &columns,
        )?;

        layer.insert(
            Point::new(1.0, 2.0),
            params!["2024-01-15", "2024-01-15T10:30:00.000Z"],
        )?;

        let features = layer.features()?;
        assert_eq!(features.len(), 1);

        let feature = &features[0];
        let date: String = feature.property("created_date").unwrap().try_into()?;
        let datetime: String = feature.property("updated_at").unwrap().try_into()?;
        assert_eq!(date, "2024-01-15");
        assert_eq!(datetime, "2024-01-15T10:30:00.000Z");

        // Verify schema metadata round-trips through get_layer
        let reloaded = gpkg.get_layer("dated_points")?;
        let date_col = reloaded
            .property_columns
            .iter()
            .find(|c| c.name == "created_date")
            .unwrap();
        let datetime_col = reloaded
            .property_columns
            .iter()
            .find(|c| c.name == "updated_at")
            .unwrap();
        assert_eq!(date_col.column_type, ColumnType::Date);
        assert_eq!(datetime_col.column_type, ColumnType::Datetime);

        Ok(())
    }

    #[test]
    fn roundtrips_blob_column() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let columns = vec![ColumnSpec {
            name: "data".to_string(),
            column_type: ColumnType::Blob,
        }];

        let layer = gpkg.create_layer(
            "blob_points",
            "geom",
            GeometryType::Point,
            DimensionSpec::xy(),
            4326,
            &columns,
        )?;

        let blob = vec![0x01u8, 0x02, 0x03];
        layer.insert(Point::new(1.0, 2.0), params![Value::Blob(blob.clone())])?;

        let features = layer.features()?;
        assert_eq!(features.len(), 1);

        let feature = &features[0];
        assert!(matches!(feature.property("data"), Some(Value::Blob(_))));

        // Verify schema metadata round-trips through get_layer
        let reloaded = gpkg.get_layer("blob_points")?;
        let col = reloaded
            .property_columns
            .iter()
            .find(|c| c.name == "data")
            .unwrap();
        assert_eq!(col.column_type, ColumnType::Blob);

        Ok(())
    }

    #[test]
    fn returns_error_for_invalid_utf8() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let columns = vec![ColumnSpec {
            name: "name".to_string(),
            column_type: ColumnType::Varchar,
        }];
        let layer = gpkg.create_layer(
            "points",
            "geom",
            GeometryType::Point,
            DimensionSpec::xy(),
            4326,
            &columns,
        )?;
        layer.insert(Point::new(1.0, 2.0), params!["alpha"])?;
        gpkg.conn
            .execute("UPDATE points SET name = CAST(x'fffe' AS TEXT)", [])?;

        // Columns are selected as geometry, primary key, and then properties.
        assert!(matches!(
            layer.features(),
            Err(GpkgError::Sql(rusqlite::Error::Utf8Error(2, _)))
        ));

        let mut batches = layer.features_batch(10)?;
        assert!(matches!(
            batches.next(),
            Some(Err(GpkgError::Sql(rusqlite::Error::Utf8Error(2, _))))
        ));
        assert!(batches.next().is_none());
        Ok(())
    }

    #[test]
    fn rejects_invalid_property_count() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let columns = vec![
            ColumnSpec {
                name: "name".to_string(),
                column_type: ColumnType::Varchar,
            },
            ColumnSpec {
                name: "value".to_string(),
                column_type: ColumnType::Integer,
            },
        ];

        let layer = gpkg.create_layer(
            "points",
            "geom",
            GeometryType::Point,
            DimensionSpec::xy(),
            4326,
            &columns,
        )?;

        let only = "only".to_string();
        let result = layer.insert(Point::new(0.0, 0.0), params![only]);
        match result {
            Err(crate::GpkgError::InvalidPropertyCount {
                expected: 2,
                got: 1,
            }) => {}
            e => panic!("expected InvalidPropertyCount error: {e:?}"),
        }

        Ok(())
    }

    #[test]
    fn params_macro_supports_nullable_values() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let columns = vec![
            ColumnSpec {
                name: "a".to_string(),
                column_type: ColumnType::Double,
            },
            ColumnSpec {
                name: "b".to_string(),
                column_type: ColumnType::Integer,
            },
        ];

        let layer = gpkg.create_layer(
            "nullable_params",
            "geom",
            GeometryType::Point,
            DimensionSpec::xy(),
            4326,
            &columns,
        )?;

        layer.insert(
            Point::new(0.0, 0.0),
            params![Some(1.0_f64), Option::<i64>::None],
        )?;

        let (a, b): (Option<f64>, Option<i64>) = layer.conn.query_row(
            "SELECT a, b FROM nullable_params WHERE fid = 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;

        assert_eq!(a, Some(1.0));
        assert_eq!(b, None);

        Ok(())
    }

    /// Create a layer of XY points with an integer property `value`.
    pub(in crate::gpkg) fn create_points(
        gpkg: &Gpkg,
        layer_name: &str,
    ) -> Result<crate::GpkgLayer> {
        gpkg.create_layer(
            layer_name,
            "geom",
            GeometryType::Point,
            DimensionSpec::xy(),
            4326,
            &[ColumnSpec {
                name: "value".to_string(),
                column_type: ColumnType::Integer,
            }],
        )
    }

    // Helpers for the tests of the spatial index.

    type RtreeRow = (i64, f64, f64, f64, f64);

    fn create_layer_of_any_geometry(gpkg: &Gpkg, layer_name: &str) -> Result<GpkgLayer> {
        gpkg.create_layer(
            layer_name,
            "geom",
            GeometryTypeSpec::Any,
            DimensionSpec::xy(),
            4326,
            &[],
        )
    }

    /// Geometries of various types in various places. Some are empty, and most
    /// of the coordinates cannot be represented exactly in the `f32` of an
    /// R-tree.
    fn sample_geometry(i: usize) -> Geometry<f64> {
        let x = ((i * 37) % 1000) as f64 * 0.1 + 0.05;
        let y = ((i * 91) % 700) as f64 * 0.1 - 35.0;
        match i % 4 {
            0 => Geometry::Point(Point::new(x, y)),
            1 => Geometry::LineString(LineString::from(vec![(x, y), (x + 0.3, y - 0.7)])),
            2 => Geometry::Polygon(Polygon::new(
                LineString::from(vec![(x, y), (x + 1.1, y), (x + 1.1, y + 2.3), (x, y)]),
                vec![],
            )),
            _ if i % 40 == 3 => Geometry::LineString(LineString::new(Vec::new())),
            _ => Geometry::MultiPoint(MultiPoint::from(vec![
                Point::new(x, y),
                Point::new(x - 5.5, y + 0.1),
            ])),
        }
    }

    fn insert_samples(layer: &GpkgLayer, indices: std::ops::Range<usize>) -> Result<()> {
        for i in indices {
            layer.insert(sample_geometry(i), params![])?;
        }
        Ok(())
    }

    fn rtree_table(layer: &GpkgLayer) -> String {
        format!("rtree_{}_{}", layer.layer_name, layer.geometry_column)
    }

    /// The content of the spatial index as SQLite returns it.
    fn rtree_rows(layer: &GpkgLayer) -> Result<Vec<RtreeRow>> {
        let sql = format!(
            r#"SELECT id, minx, maxx, miny, maxy FROM "{}" ORDER BY id"#,
            rtree_table(layer).replace('"', "\"\"")
        );
        let rows = layer
            .conn
            .prepare(&sql)?
            .query_map([], |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<RtreeRow>>>()?;
        Ok(rows)
    }

    /// The ids that the spatial index finds in the window `[minx, maxx, miny, maxy]`.
    fn rtree_window(layer: &GpkgLayer, window: [f64; 4]) -> Result<Vec<i64>> {
        let sql = format!(
            r#"SELECT id FROM "{}"
               WHERE maxx >= ?1 AND minx <= ?2 AND maxy >= ?3 AND miny <= ?4 ORDER BY id"#,
            rtree_table(layer).replace('"', "\"\"")
        );
        let ids = layer
            .conn
            .prepare(&sql)?
            .query_map(window, |row| row.get(0))?
            .collect::<rusqlite::Result<Vec<i64>>>()?;
        Ok(ids)
    }

    /// The verdict of SQLite's own integrity check of the spatial index.
    fn rtreecheck(layer: &GpkgLayer) -> Result<String> {
        Ok(layer
            .conn
            .query_row("SELECT rtreecheck(?1)", [rtree_table(layer)], |row| {
                row.get(0)
            })?)
    }

    /// The names and the definitions of the triggers on the table of the layer.
    fn triggers(layer: &GpkgLayer) -> Result<Vec<(String, String)>> {
        let triggers = layer
            .conn
            .prepare(
                "SELECT name, sql FROM sqlite_master
                 WHERE type = 'trigger' AND tbl_name = ?1 ORDER BY name",
            )?
            .query_map([&layer.layer_name], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect::<rusqlite::Result<Vec<(String, String)>>>()?;
        Ok(triggers)
    }

    fn feature_ids(layer: &GpkgLayer) -> Result<Vec<i64>> {
        Ok(layer
            .features()?
            .iter()
            .map(|feature| feature.id())
            .collect())
    }

    #[test]
    fn bulk_write_builds_the_same_index_as_separate_inserts() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let one_by_one = create_layer_of_any_geometry(&gpkg, "one_by_one")?;
        insert_samples(&one_by_one, 0..3000)?;

        let bulk = create_layer_of_any_geometry(&gpkg, "bulk")?;
        let returned = bulk.bulk_write(|| {
            insert_samples(&bulk, 0..3000)?;
            Ok("returned by the closure")
        })?;
        assert_eq!(returned, "returned by the closure");

        assert_eq!(feature_ids(&bulk)?, feature_ids(&one_by_one)?);
        assert_eq!(rtreecheck(&bulk)?, "ok");
        let rows = rtree_rows(&bulk)?;
        assert_eq!(rows, rtree_rows(&one_by_one)?);
        // The empty geometries are not in the index.
        assert_eq!(rows.len(), 3000 - 75);

        // The index of 2925 rows has 64 leaves, which do not fit in the root.
        // It finds the rows as the other one does.
        let depth: i64 = bulk.conn.query_row(
            "SELECT rtreedepth(data) FROM rtree_bulk_geom_node WHERE nodeno = 1",
            [],
            |row| row.get(0),
        )?;
        assert_eq!(depth, 2);
        let window = [10.0, 20.0, -5.0, 5.0];
        let found = rtree_window(&bulk, window)?;
        assert_eq!(found, rtree_window(&one_by_one, window)?);
        assert!(found.len() > 10, "{}", found.len());

        Ok(())
    }

    #[test]
    fn bulk_write_keeps_the_index_maintained_afterwards() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_layer_of_any_geometry(&gpkg, "points")?;
        let triggers_before = triggers(&layer)?;
        assert_eq!(triggers_before.len(), 7);

        layer.bulk_write(|| insert_samples(&layer, 0..500))?;
        // The triggers are back exactly as they were.
        assert_eq!(triggers(&layer)?, triggers_before);
        assert!(layer.conn.is_autocommit());

        // Changes after the bulk write update the index.
        let id = layer.insert(Point::new(1000.5, 2000.5), params![])?;
        assert_eq!(
            rtree_window(&layer, [1000.0, 1001.0, 2000.0, 2001.0])?,
            [id]
        );

        layer.update(Point::new(-1000.5, -2000.5), params![], id)?;
        assert!(rtree_window(&layer, [1000.0, 1001.0, 2000.0, 2001.0])?.is_empty());
        assert_eq!(
            rtree_window(&layer, [-1001.0, -1000.0, -2001.0, -2000.0])?,
            [id]
        );
        assert_eq!(rtreecheck(&layer)?, "ok");

        layer.truncate()?;
        assert!(rtree_rows(&layer)?.is_empty());
        assert_eq!(rtreecheck(&layer)?, "ok");

        Ok(())
    }

    #[test]
    fn bulk_write_indexes_everything_in_the_layer() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        // What the layer should be in the end, written without bulk_write().
        let expected = create_layer_of_any_geometry(&gpkg, "expected")?;
        insert_samples(&expected, 0..400)?;
        expected.update(Point::new(77.7, 7.77), params![], 10)?;
        expected
            .conn
            .execute("DELETE FROM expected WHERE fid % 7 = 0", [])?;

        // The features that were there before are kept in the index, and the
        // updates and the deletions within bulk_write() are reflected.
        let layer = create_layer_of_any_geometry(&gpkg, "layer")?;
        insert_samples(&layer, 0..100)?;
        layer.bulk_write(|| {
            insert_samples(&layer, 100..400)?;
            layer.update(Point::new(77.7, 7.77), params![], 10)?;
            layer
                .conn
                .execute("DELETE FROM layer WHERE fid % 7 = 0", [])?;
            Ok(())
        })?;

        assert_eq!(rtreecheck(&layer)?, "ok");
        assert_eq!(rtree_rows(&layer)?, rtree_rows(&expected)?);

        // Down to an empty index.
        layer.bulk_write(|| layer.truncate())?;
        assert_eq!(rtreecheck(&layer)?, "ok");
        assert!(rtree_rows(&layer)?.is_empty());

        Ok(())
    }

    #[test]
    fn bulk_write_rolls_back_on_error() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_layer_of_any_geometry(&gpkg, "points")?;
        insert_samples(&layer, 0..100)?;
        let triggers_before = triggers(&layer)?;
        let rows_before = rtree_rows(&layer)?;
        let ids_before = feature_ids(&layer)?;

        let result: Result<()> = layer.bulk_write(|| {
            insert_samples(&layer, 100..200)?;
            assert_eq!(feature_ids(&layer)?.len(), 200);
            Err(GpkgError::NullGeometryValue)
        });
        assert!(matches!(result, Err(GpkgError::NullGeometryValue)));

        assert!(layer.conn.is_autocommit());
        assert_eq!(feature_ids(&layer)?, ids_before);
        assert_eq!(triggers(&layer)?, triggers_before);
        assert_eq!(rtree_rows(&layer)?, rows_before);
        assert_eq!(rtreecheck(&layer)?, "ok");

        // A panic rolls back as well.
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            layer.bulk_write(|| -> Result<()> {
                insert_samples(&layer, 100..200)?;
                panic!("panic in bulk_write");
            })
        }));
        assert!(panicked.is_err());
        assert!(layer.conn.is_autocommit());
        assert_eq!(feature_ids(&layer)?, ids_before);
        assert_eq!(triggers(&layer)?, triggers_before);

        // The layer still works.
        insert_samples(&layer, 100..101)?;
        assert_eq!(rtree_rows(&layer)?.len(), rows_before.len() + 1);

        Ok(())
    }

    #[test]
    fn bulk_write_fails_if_sqlite_rolled_back() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_points(&gpkg, "points")?;
        layer.insert(Point::new(0.0, 0.0), params![0])?;
        // Make SQLite roll back the whole transaction, as on a full disk.
        layer.conn.execute_batch(
            "CREATE TRIGGER fail BEFORE INSERT ON points WHEN NEW.value = 13
             BEGIN SELECT RAISE(ROLLBACK, 'unlucky'); END",
        )?;
        let triggers_before = triggers(&layer)?;

        // The closure ignores the errors and returns Ok.
        let result = layer.bulk_write(|| {
            for i in [1, 13, 2] {
                let _ = layer.insert(Point::new(i as f64, 0.0), params![i]);
            }
            Ok(())
        });
        assert!(matches!(result, Err(GpkgError::TransactionRolledBack)));

        // The insert before the rollback is gone, and the one after it was
        // committed on its own, with the triggers and the index intact.
        let xs: Vec<f64> = rtree_rows(&layer)?.iter().map(|row| row.1).collect();
        assert_eq!(xs, [0.0, 2.0]);
        assert_eq!(feature_ids(&layer)?.len(), 2);
        assert_eq!(rtreecheck(&layer)?, "ok");
        assert_eq!(triggers(&layer)?, triggers_before);
        assert!(layer.conn.is_autocommit());

        // So was the extent.
        assert_eq!(recorded_extent(&layer)?, Some([0.0, 0.0, 2.0, 0.0]));

        // `truncate()` and a nested `bulk_write()` aren't put off either.
        let result = layer.bulk_write(|| {
            let _ = layer.insert(Point::new(13.0, 0.0), params![13]);
            layer.truncate()?;
            assert_eq!(recorded_extent(&layer)?, None);
            layer.bulk_write(|| layer.insert(Point::new(3.0, 1.0), params![3]))?;
            assert_eq!(recorded_extent(&layer)?, Some([3.0, 1.0, 3.0, 1.0]));
            layer.insert(Point::new(4.0, 1.0), params![4])
        });
        assert!(matches!(result, Err(GpkgError::TransactionRolledBack)));
        assert_eq!(recorded_extent(&layer)?, Some([3.0, 1.0, 4.0, 1.0]));

        Ok(())
    }

    #[test]
    fn bulk_write_works_in_transaction() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_layer_of_any_geometry(&gpkg, "layer")?;
        create_layer_of_any_geometry(&gpkg, "other")?;

        gpkg.transaction(|| {
            insert_samples(&layer, 0..50)?;
            layer.bulk_write(|| {
                insert_samples(&layer, 50..100)?;
                // This has a transaction of its own.
                gpkg.delete_layer("other")
            })?;
            insert_samples(&layer, 100..150)
        })?;

        assert_eq!(gpkg.list_layers()?, ["layer"]);
        assert_eq!(rtreecheck(&layer)?, "ok");
        assert_eq!(rtree_rows(&layer)?.len(), 150 - 4);

        Ok(())
    }

    #[test]
    fn bulk_write_rolls_back_if_the_index_cannot_be_rebuilt() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_layer_of_any_geometry(&gpkg, "points")?;
        insert_samples(&layer, 0..100)?;
        let triggers_before = triggers(&layer)?;
        let rows_before = rtree_rows(&layer)?;

        // Without bulk_write(), the triggers reject a geometry that is not a
        // GeoPackage geometry as soon as it is inserted.
        let insert_invalid_geometry = "INSERT INTO points (geom) VALUES (x'0102')";
        assert!(layer.conn.execute(insert_invalid_geometry, []).is_err());

        // Within bulk_write(), it is rejected when the index is rebuilt, and
        // the rows written along with it are gone, too.
        let result = layer.bulk_write(|| {
            insert_samples(&layer, 100..200)?;
            layer.conn.execute(insert_invalid_geometry, [])?;
            Ok(())
        });
        assert!(
            matches!(
                result,
                Err(GpkgError::InvalidGpkgGeometryLength { len: 2, minimum: 8 })
            ),
            "{result:?}"
        );

        assert!(layer.conn.is_autocommit());
        assert_eq!(feature_ids(&layer)?.len(), 100);
        assert_eq!(triggers(&layer)?, triggers_before);
        assert_eq!(rtree_rows(&layer)?, rows_before);
        assert_eq!(rtreecheck(&layer)?, "ok");

        Ok(())
    }

    #[test]
    fn bulk_write_can_be_nested() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let expected = create_layer_of_any_geometry(&gpkg, "expected")?;
        insert_samples(&expected, 0..100)?;
        insert_samples(&expected, 200..300)?;

        let layer = create_layer_of_any_geometry(&gpkg, "layer")?;
        let other = create_layer_of_any_geometry(&gpkg, "other")?;
        let triggers_before = triggers(&layer)?;

        layer.bulk_write(|| {
            insert_samples(&layer, 0..100)?;
            // Another layer.
            other.bulk_write(|| insert_samples(&other, 0..50))?;
            // The same layer, rolled back: only the inner one is undone.
            let inner: Result<()> = layer.bulk_write(|| {
                insert_samples(&layer, 100..200)?;
                Err(GpkgError::NullGeometryValue)
            });
            assert!(inner.is_err());
            // The same layer, kept.
            layer.bulk_write(|| insert_samples(&layer, 200..300))
        })?;

        assert!(layer.conn.is_autocommit());
        assert_eq!(triggers(&layer)?, triggers_before);
        assert_eq!(rtreecheck(&layer)?, "ok");
        assert_eq!(rtreecheck(&other)?, "ok");
        assert_eq!(rtree_rows(&other)?.len(), 50 - 2);
        // The ids differ from `expected` because of the rolled back rows, so
        // compare the boxes.
        let boxes = |layer: &GpkgLayer| -> Result<Vec<[u64; 4]>> {
            let mut boxes: Vec<[u64; 4]> = rtree_rows(layer)?
                .into_iter()
                .map(|(_, minx, maxx, miny, maxy)| [minx, maxx, miny, maxy].map(f64::to_bits))
                .collect();
            boxes.sort();
            Ok(boxes)
        };
        assert_eq!(boxes(&layer)?, boxes(&expected)?);

        Ok(())
    }

    #[test]
    fn bulk_write_keeps_the_insert_statement_only_while_it_runs() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_points(&gpkg, "points")?;
        let connections = Rc::strong_count(&gpkg.conn);

        layer.bulk_write(|| {
            layer.insert(Point::new(1.0, 1.0), params![1])?;
            // The kept statement holds the connection.
            assert_eq!(Rc::strong_count(&gpkg.conn), connections + 1);
            assert!(!gpkg.conn.is_busy());

            // Another handle, and one that was opened before the table changed.
            let other = gpkg.get_layer("points")?;
            other.insert(Point::new(2.0, 2.0), params![2])?;
            gpkg.conn
                .execute_batch("ALTER TABLE points ADD COLUMN note TEXT")?;
            layer.insert(Point::new(3.0, 3.0), params![3])?;
            let altered = gpkg.get_layer("points")?;
            altered.insert(Point::new(4.0, 4.0), params![4, "note"])?;
            layer.insert(Point::new(5.0, 5.0), params![5])?;

            layer.bulk_write(|| layer.insert(Point::new(6.0, 6.0), params![6]))?;
            assert_eq!(Rc::strong_count(&gpkg.conn), connections + 3);

            // Savepoints can be rolled back while the statement is kept.
            let undone: Result<()> = gpkg.transaction(|| {
                layer.insert(Point::new(7.0, 7.0), params![7])?;
                Err(GpkgError::NullGeometryValue)
            });
            assert!(undone.is_err());
            Ok(())
        })?;
        assert_eq!(Rc::strong_count(&gpkg.conn), connections);
        let layer = gpkg.get_layer("points")?;
        let rows: Vec<(i64, Option<String>)> = layer
            .features()?
            .iter()
            .map(|f| {
                Ok((
                    f.property("value").expect("value").try_into()?,
                    f.property("note").expect("note").try_into()?,
                ))
            })
            .collect::<Result<_>>()?;
        let note = Some("note".to_string());
        assert_eq!(
            rows,
            [
                (1, None),
                (2, None),
                (3, None),
                (4, note),
                (5, None),
                (6, None)
            ]
        );
        assert_eq!(rtreecheck(&layer)?, "ok");

        // It is dropped when the closure fails, too.
        let connections = Rc::strong_count(&gpkg.conn);
        let result: Result<()> = layer.bulk_write(|| {
            layer.insert(Point::new(8.0, 8.0), params![8, "note"])?;
            Err(GpkgError::NullGeometryValue)
        });
        assert!(result.is_err());
        assert_eq!(Rc::strong_count(&gpkg.conn), connections);
        assert!(gpkg.conn.is_autocommit());
        assert_eq!(feature_ids(&layer)?.len(), 6);
        Ok(())
    }

    /// Recreate the table of the layer `points` with other definitions of the
    /// columns, but with the same triggers.
    fn redefine_points(gpkg: &Gpkg, columns: &str) -> Result<GpkgLayer> {
        let layer = create_points(gpkg, "points")?;
        let triggers = triggers(&layer)?;
        gpkg.conn.execute_batch(&format!(
            "DROP TABLE points; CREATE TABLE points ({columns});"
        ))?;
        for (_, sql) in triggers {
            gpkg.conn.execute_batch(&sql)?;
        }
        gpkg.get_layer("points")
    }

    /// Do the same with and without `bulk_write()`, and compare the layers.
    /// Returns how many times `bulk_write()` read the table to build the index.
    fn compare_bulk_write(
        setup: impl Fn(&Gpkg) -> Result<GpkgLayer>,
        write: impl Fn(&Gpkg, &GpkgLayer) -> Result<()>,
    ) -> Result<usize> {
        let mut results = Vec::new();
        for is_bulk in [false, true] {
            let gpkg = Gpkg::open_in_memory()?;
            // Otherwise, the row that `ON CONFLICT REPLACE` deletes stays in the
            // index that the triggers maintain.
            gpkg.conn.execute_batch("PRAGMA recursive_triggers = ON")?;
            let layer = setup(&gpkg)?;
            let reads_before = TABLE_READS.get();
            if is_bulk {
                layer.bulk_write(|| write(&gpkg, &layer))?;
            } else {
                write(&gpkg, &layer)?;
            }
            let reads = TABLE_READS.get() - reads_before;

            assert_eq!(rtreecheck(&layer)?, "ok");
            let rows = rtree_rows(&layer)?;
            if is_bulk {
                assert_eq!(recorded_extent(&layer)?, layer.extent()?);
            }
            // The index is also what a rebuild from the table makes.
            layer.rebuild_spatial_index()?;
            assert_eq!(rtree_rows(&layer)?, rows);
            results.push((rows, feature_ids(&layer)?, reads));
        }
        let (bulk, one_by_one) = (results.pop().unwrap(), results.pop().unwrap());
        assert_eq!((&bulk.0, &bulk.1), (&one_by_one.0, &one_by_one.1));
        Ok(bulk.2)
    }

    fn insert_points(layer: &GpkgLayer, values: std::ops::Range<i64>) -> Result<()> {
        for i in values {
            layer.insert(Point::new(i as f64 + 0.1, -0.1 * i as f64), params![i])?;
        }
        Ok(())
    }

    #[test]
    fn bulk_write_does_not_read_the_table_after_inserts_alone() -> Result<()> {
        type Write = fn(&Gpkg, &GpkgLayer) -> Result<()>;
        let cases: &[(&str, Write)] = &[
            ("nothing", |_, _| Ok(())),
            ("inserts", |_, layer| insert_points(layer, 0..200)),
            ("geometries without bounds", |_, layer| {
                insert_points(layer, 0..5)?;
                layer.insert(None::<Point>, params![5])?;
                layer.insert(Point::new(f64::NAN, f64::NAN), params![6])?;
                layer.insert(Point::new(f64::NAN, 7.0), params![7])?;
                insert_points(layer, 8..10)
            }),
            ("another handle", |gpkg, layer| {
                insert_points(layer, 0..5)?;
                insert_points(&gpkg.get_layer("points")?, 5..10)?;
                insert_points(layer, 10..15)
            }),
            ("nested", |_, layer| {
                insert_points(layer, 0..5)?;
                layer.bulk_write(|| insert_points(layer, 5..10))?;
                insert_points(layer, 10..15)
            }),
            ("changes of no row", |_, layer| {
                insert_points(layer, 0..5)?;
                assert!(!layer.update(Point::new(1.0, 1.0), params![1], 100)?);
                assert!(!layer.delete(100)?);
                insert_points(layer, 5..10)
            }),
            ("committed inner transaction", |gpkg, layer| {
                gpkg.transaction(|| insert_points(layer, 0..5))?;
                insert_points(layer, 5..10)
            }),
        ];
        for (name, write) in cases {
            let reads = compare_bulk_write(|gpkg| create_points(gpkg, "points"), write)?;
            assert_eq!(reads, 0, "{name}");
        }

        // An insertion that fails doesn't change anything.
        let reads = compare_bulk_write(
            |gpkg| {
                let columns = "fid INTEGER PRIMARY KEY, geom POINT, value INTEGER UNIQUE";
                redefine_points(gpkg, columns)
            },
            |_, layer| {
                insert_points(layer, 0..5)?;
                assert!(insert_points(layer, 0..1).is_err());
                insert_points(layer, 5..10)
            },
        )?;
        assert_eq!(reads, 0);
        Ok(())
    }

    #[test]
    fn bulk_write_reads_the_table_if_it_did_more_than_insert() -> Result<()> {
        type Write = fn(&Gpkg, &GpkgLayer) -> Result<()>;
        let cases: &[(&str, Write)] = &[
            ("update", |_, layer| {
                insert_points(layer, 0..10)?;
                layer.update(Point::new(50.0, 50.0), params![0], 3)?;
                insert_points(layer, 10..20)
            }),
            ("delete", |_, layer| {
                insert_points(layer, 0..10)?;
                layer.delete(10)?;
                // This reuses the ID.
                insert_points(layer, 10..20)
            }),
            ("truncate", |_, layer| {
                insert_points(layer, 0..10)?;
                layer.truncate()?;
                insert_points(layer, 20..25)
            }),
            ("update of another handle", |gpkg, layer| {
                insert_points(layer, 0..10)?;
                gpkg.get_layer("points")?
                    .update(Point::new(50.0, 50.0), params![0], 3)?;
                Ok(())
            }),
            ("SQL that updates", |gpkg, layer| {
                insert_points(layer, 0..10)?;
                gpkg.conn.execute(
                    "UPDATE points SET geom = (SELECT geom FROM points WHERE fid = 1) WHERE fid = 5",
                    [],
                )?;
                Ok(())
            }),
            ("SQL that keeps the number of rows", |gpkg, layer| {
                insert_points(layer, 0..10)?;
                gpkg.conn.execute_batch(
                    "INSERT INTO points (fid, geom) SELECT 100, geom FROM points WHERE fid = 1;
                     DELETE FROM points WHERE fid = 5;",
                )?;
                Ok(())
            }),
            ("rolled back transaction", |gpkg, layer| {
                insert_points(layer, 0..10)?;
                let result: Result<()> = gpkg.transaction(|| {
                    insert_points(layer, 30..35)?;
                    Err(GpkgError::NullGeometryValue)
                });
                assert!(result.is_err());
                // As many as were rolled back, and with the same IDs.
                insert_points(layer, 10..15)
            }),
            ("rolled back nested bulk_write()", |_, layer| {
                insert_points(layer, 0..10)?;
                let result: Result<()> = layer.bulk_write(|| {
                    insert_points(layer, 30..35)?;
                    Err(GpkgError::NullGeometryValue)
                });
                assert!(result.is_err());
                Ok(())
            }),
            ("rolled back update", |gpkg, layer| {
                insert_points(layer, 0..10)?;
                let result: Result<()> = gpkg.transaction(|| {
                    layer.update(Point::new(50.0, 50.0), params![0], 3)?;
                    Err(GpkgError::NullGeometryValue)
                });
                assert!(result.is_err());
                Ok(())
            }),
            ("another table", |gpkg, layer| {
                insert_points(layer, 0..10)?;
                insert_points(&create_points(gpkg, "other")?, 0..5)
            }),
            ("change of the schema", |gpkg, layer| {
                insert_points(layer, 0..10)?;
                Ok(gpkg
                    .conn
                    .execute_batch("ALTER TABLE points ADD COLUMN note TEXT")?)
            }),
        ];
        for (name, write) in cases {
            let reads = compare_bulk_write(|gpkg| create_points(gpkg, "points"), write)?;
            assert_eq!(reads, 1, "{name}");
        }

        // The layer has rows at the beginning.
        let setup = |gpkg: &Gpkg| {
            let layer = create_points(gpkg, "points")?;
            insert_points(&layer, 100..103)?;
            Ok(layer)
        };
        let reads = compare_bulk_write(setup, |_, layer| insert_points(layer, 0..10))?;
        assert_eq!(reads, 1);
        let reads = compare_bulk_write(setup, |_, layer| {
            layer.truncate()?;
            insert_points(layer, 0..10)
        })?;
        assert_eq!(reads, 1);
        Ok(())
    }

    #[test]
    fn bulk_write_reads_the_table_if_it_is_another_one() -> Result<()> {
        // As many rows as were inserted, but others. SQLite counts neither the
        // rows of a dropped table nor those of a renamed one.
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_points(&gpkg, "points")?;
        insert_points(&layer, 50..60)?;
        gpkg.conn.execute_batch(
            "CREATE TABLE spare (fid INTEGER PRIMARY KEY, geom POINT, value INTEGER);
             INSERT INTO spare SELECT * FROM points;",
        )?;
        layer.truncate()?;

        let reads_before = TABLE_READS.get();
        layer.bulk_write(|| {
            insert_points(&layer, 0..10)?;
            Ok(gpkg
                .conn
                .execute_batch("DROP TABLE points; ALTER TABLE spare RENAME TO points;")?)
        })?;
        assert_eq!(TABLE_READS.get() - reads_before, 1);
        assert_eq!(rtreecheck(&layer)?, "ok");
        assert_eq!(rtree_window(&layer, [50.0, 60.0, -10.0, 0.0])?.len(), 10);
        Ok(())
    }

    #[test]
    fn bulk_write_reads_the_table_if_an_insert_changed_other_rows() -> Result<()> {
        // Triggers of the user
        for body in [
            "AFTER INSERT ON points WHEN new.value = 5 BEGIN
                   UPDATE points SET geom = new.geom WHERE fid = 2;
                 END",
            "AFTER INSERT ON points BEGIN
                   DELETE FROM points WHERE fid = new.fid - 3;
                 END",
            "BEFORE INSERT ON points WHEN new.value < 100 BEGIN
                   INSERT INTO points (geom, value) VALUES (new.geom, new.value + 100);
                 END",
        ] {
            let reads = compare_bulk_write(
                |gpkg| {
                    let layer = create_points(gpkg, "points")?;
                    gpkg.conn
                        .execute_batch(&format!("CREATE TRIGGER of_user {body}"))?;
                    Ok(layer)
                },
                |_, layer| insert_points(layer, 0..10),
            )?;
            assert_eq!(reads, 1, "{body}");
        }

        // A trigger that adds another row for the one that it skips, so there are
        // as many rows as calls of `insert()`. Without `bulk_write()`, the failure
        // of `insert()` undoes this, so compare with a rebuild instead.
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_points(&gpkg, "points")?;
        gpkg.conn.execute_batch(
            "CREATE TRIGGER of_user BEFORE INSERT ON points WHEN new.value = 5 BEGIN
               INSERT INTO points (fid, geom, value) VALUES (50, new.geom, 6);
               SELECT RAISE(IGNORE);
             END",
        )?;
        let reads_before = TABLE_READS.get();
        layer.bulk_write(|| {
            insert_points(&layer, 0..5)?;
            assert!(insert_points(&layer, 5..6).is_err());
            insert_points(&layer, 7..10)
        })?;
        assert_eq!(TABLE_READS.get() - reads_before, 1);
        assert_eq!(rtreecheck(&layer)?, "ok");
        let rows = rtree_rows(&layer)?;
        assert_eq!(rows.len(), 9);
        layer.rebuild_spatial_index()?;
        assert_eq!(rtree_rows(&layer)?, rows);

        // The row with the same value is deleted, which SQLite doesn't count.
        let reads = compare_bulk_write(
            |gpkg| {
                let columns = "fid INTEGER PRIMARY KEY, geom POINT,
                               value INTEGER UNIQUE ON CONFLICT REPLACE";
                redefine_points(gpkg, columns)
            },
            |_, layer| {
                insert_points(layer, 0..10)?;
                layer.insert(Point::new(50.0, 50.0), params![3])?;
                insert_points(layer, 10..20)
            },
        )?;
        assert_eq!(reads, 1);
        Ok(())
    }

    #[test]
    fn bulk_write_reads_the_table_if_the_primary_key_is_not_the_rowid() -> Result<()> {
        let columns = "geom POINT, value INTEGER, fid INT PRIMARY KEY DEFAULT 5";
        let write = |_: &Gpkg, layer: &GpkgLayer| insert_points(layer, 0..1);
        let reads = compare_bulk_write(|gpkg| redefine_points(gpkg, columns), write)?;
        assert_eq!(reads, 1);

        // The handle was opened when the key was still the rowid. The ID that it
        // returns is wrong, but the index must not be.
        let gpkg = Gpkg::open_in_memory()?;
        let stale = create_points(&gpkg, "stale")?;
        gpkg.conn.execute_batch("DROP TABLE stale")?;
        let triggers: Vec<(String, String)> = {
            let layer = redefine_points(&gpkg, columns)?;
            triggers(&layer)?
        };
        assert_eq!(triggers.len(), 7);
        gpkg.conn.execute_batch(
            "CREATE TABLE stale (geom POINT, value INTEGER, fid INT PRIMARY KEY DEFAULT 5)",
        )?;
        for (_, sql) in &triggers {
            gpkg.conn.execute_batch(&sql.replace("points", "stale"))?;
        }
        let reads_before = TABLE_READS.get();
        stale.bulk_write(|| insert_points(&stale, 0..1))?;
        assert_eq!(TABLE_READS.get() - reads_before, 1);
        assert_eq!(rtreecheck(&stale)?, "ok");
        let ids: Vec<i64> = rtree_rows(&stale)?.iter().map(|row| row.0).collect();
        assert_eq!(ids, [5]);
        Ok(())
    }

    #[test]
    fn bulk_write_reads_the_table_if_a_stale_handle_has_another_primary_key() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let stale = redefine_points(
            &gpkg,
            "code INT PRIMARY KEY DEFAULT 70, geom POINT, value INTEGER",
        )?;
        let triggers = triggers(&stale)?;
        gpkg.conn.execute_batch(
            "DROP TABLE points;
             CREATE TABLE points (
               fid INTEGER PRIMARY KEY, geom POINT, value INTEGER, code INT DEFAULT 70
             );",
        )?;
        for (_, sql) in triggers {
            gpkg.conn.execute_batch(&sql)?;
        }
        let layer = gpkg.get_layer("points")?;

        let reads_before = TABLE_READS.get();
        layer.bulk_write(|| {
            // The handle returns what it takes for the primary key.
            assert_eq!(stale.insert(Point::new(1.0, 1.0), params![1])?, 70);
            Ok(())
        })?;
        assert_eq!(TABLE_READS.get() - reads_before, 1);
        let ids: Vec<i64> = rtree_rows(&layer)?.iter().map(|row| row.0).collect();
        assert_eq!(ids, [1]);
        assert_eq!(rtreecheck(&layer)?, "ok");
        Ok(())
    }

    #[test]
    fn bulk_write_of_two_layers_builds_both_indexes() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let expected = create_points(&gpkg, "expected")?;
        insert_points(&expected, 0..100)?;

        let outer = create_points(&gpkg, "outer")?;
        let inner = create_points(&gpkg, "inner")?;
        let reads_before = TABLE_READS.get();
        outer.bulk_write(|| {
            insert_points(&outer, 0..50)?;
            inner.bulk_write(|| insert_points(&inner, 0..100))?;
            assert_eq!(TABLE_READS.get() - reads_before, 0);
            insert_points(&outer, 50..100)
        })?;
        assert_eq!(TABLE_READS.get() - reads_before, 1);
        for layer in [&outer, &inner] {
            assert_eq!(rtreecheck(layer)?, "ok");
            assert_eq!(rtree_rows(layer)?, rtree_rows(&expected)?);
        }
        Ok(())
    }

    #[test]
    fn rebuild_spatial_index_always_reads_the_table() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_points(&gpkg, "points")?;
        layer.bulk_write(|| {
            insert_points(&layer, 0..10)?;
            let reads_before = TABLE_READS.get();
            // There is no index to rebuild while `bulk_write()` is running.
            assert!(layer.rebuild_spatial_index().is_err());
            assert_eq!(TABLE_READS.get(), reads_before);
            Ok(())
        })?;
        let rows = rtree_rows(&layer)?;
        let reads_before = TABLE_READS.get();
        layer.rebuild_spatial_index()?;
        assert_eq!(TABLE_READS.get() - reads_before, 1);
        assert_eq!(rtree_rows(&layer)?, rows);
        Ok(())
    }

    #[test]
    fn bulk_write_fails_if_the_layer_is_deleted_in_it() -> Result<()> {
        for recreates in [false, true] {
            let gpkg = Gpkg::open_in_memory()?;
            let layer = create_points(&gpkg, "points")?;
            let result = layer.bulk_write(|| {
                insert_points(&layer, 0..10)?;
                gpkg.delete_layer("points")?;
                if recreates {
                    insert_points(&create_points(&gpkg, "points")?, 0..10)?;
                }
                Ok(())
            });
            assert!(result.is_err());
            // Everything is as before.
            assert!(feature_ids(&layer)?.is_empty());
            assert_eq!(triggers(&layer)?.len(), 7);
            assert_eq!(rtreecheck(&layer)?, "ok");
        }
        Ok(())
    }

    #[test]
    fn bulk_write_works_with_names_that_need_quoting() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = gpkg.create_layer(
            r#"my-"layer""#,
            "the geom",
            GeometryTypeSpec::Any,
            DimensionSpec::xy(),
            4326,
            &[],
        )?;
        let triggers_before = triggers(&layer)?;

        layer.bulk_write(|| insert_samples(&layer, 0..200))?;

        assert_eq!(triggers(&layer)?, triggers_before);
        assert_eq!(rtreecheck(&layer)?, "ok");
        assert_eq!(rtree_rows(&layer)?.len(), 200 - 5);

        layer.insert(Point::new(1000.5, 2000.5), params![])?;
        assert_eq!(rtree_rows(&layer)?.len(), 200 - 5 + 1);

        Ok(())
    }

    #[test]
    fn bulk_write_on_geopackage_written_by_gdal() -> Result<()> {
        let gpkg = Gpkg::from_bytes(std::fs::read(generated_gpkg_path()).expect("read the file"))?;
        let layer = gpkg.get_layer("points")?;
        let triggers_before = triggers(&layer)?;
        let ids_before = feature_ids(&layer)?;
        assert_eq!(ids_before.len(), 5);

        layer.bulk_write(|| {
            for i in 0..100 {
                layer.insert(
                    Point::new(i as f64, -(i as f64)),
                    params!["bulk", i as i64, 0.5_f64, true, "note"],
                )?;
            }
            Ok(())
        })?;

        // The triggers of GDAL are put back, not replaced by the ones of this
        // crate.
        assert_eq!(triggers(&layer)?, triggers_before);
        assert_eq!(rtreecheck(&layer)?, "ok");
        let indexed_ids: Vec<i64> = rtree_rows(&layer)?.iter().map(|row| row.0).collect();
        assert_eq!(indexed_ids, feature_ids(&layer)?);
        assert_eq!(indexed_ids.len(), 105);
        // One of the points of the file: POINT (139.7 35.6895).
        assert_eq!(
            rtree_window(&layer, [139.699, 139.701, 35.689, 35.69])?,
            [1]
        );

        Ok(())
    }

    #[test]
    fn rebuild_spatial_index_restores_the_index() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_layer_of_any_geometry(&gpkg, "points")?;
        insert_samples(&layer, 0..1000)?;
        let rows = rtree_rows(&layer)?;
        let triggers_before = triggers(&layer)?;

        // Rebuilding a correct index changes its structure, not its content.
        layer.rebuild_spatial_index()?;
        assert_eq!(rtreecheck(&layer)?, "ok");
        assert_eq!(rtree_rows(&layer)?, rows);

        // An index that lost its content gets it back.
        layer.conn.execute("DELETE FROM rtree_points_geom", [])?;
        assert!(rtree_rows(&layer)?.is_empty());
        layer.rebuild_spatial_index()?;
        assert_eq!(rtreecheck(&layer)?, "ok");
        assert_eq!(rtree_rows(&layer)?, rows);

        // So does a damaged one, whose rows cannot even be deleted.
        layer
            .conn
            .execute("DELETE FROM rtree_points_geom_node WHERE nodeno = 2", [])?;
        assert!(
            layer
                .conn
                .execute("DELETE FROM rtree_points_geom", [])
                .is_err()
        );
        layer.rebuild_spatial_index()?;
        assert_eq!(rtreecheck(&layer)?, "ok");
        assert_eq!(rtree_rows(&layer)?, rows);

        assert_eq!(triggers(&layer)?, triggers_before);
        assert!(layer.conn.is_autocommit());

        Ok(())
    }

    #[test]
    fn layer_without_spatial_index() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_layer_of_any_geometry(&gpkg, "points")?;
        // Remove the spatial index as another tool would.
        layer.conn.execute_batch(
            "DROP TRIGGER rtree_points_geom_insert;
             DROP TRIGGER rtree_points_geom_update2;
             DROP TRIGGER rtree_points_geom_update4;
             DROP TRIGGER rtree_points_geom_update5;
             DROP TRIGGER rtree_points_geom_update6;
             DROP TRIGGER rtree_points_geom_update7;
             DROP TRIGGER rtree_points_geom_delete;
             DROP TABLE rtree_points_geom;
             DELETE FROM gpkg_extensions WHERE table_name = 'points';",
        )?;

        let result = layer.rebuild_spatial_index();
        assert!(
            matches!(&result, Err(GpkgError::MissingSpatialIndex { layer_name }) if layer_name == "points"),
            "{result:?}"
        );

        // bulk_write() is still a transaction.
        layer.bulk_write(|| insert_samples(&layer, 0..10))?;
        assert_eq!(feature_ids(&layer)?.len(), 10);
        let result: Result<()> = layer.bulk_write(|| {
            insert_samples(&layer, 10..20)?;
            Err(GpkgError::NullGeometryValue)
        });
        assert!(result.is_err());
        assert_eq!(feature_ids(&layer)?.len(), 10);
        assert!(triggers(&layer)?.is_empty());

        Ok(())
    }

    /// The ids of the samples whose bounding box intersects the box, computed
    /// without SQLite.
    fn expected_ids_in_bbox(indices: std::ops::Range<usize>, bbox: [f64; 4]) -> Vec<i64> {
        indices
            .filter(|i| {
                let is_inverted = bbox[0] > bbox[2] || bbox[1] > bbox[3];
                crate::bounds::Bounds::from_geometry(&sample_geometry(*i)).is_some_and(|b| {
                    !is_inverted
                        && b.maxx >= bbox[0]
                        && b.maxy >= bbox[1]
                        && b.minx <= bbox[2]
                        && b.miny <= bbox[3]
                })
            })
            // The ids are assigned from 1.
            .map(|i| i as i64 + 1)
            .collect()
    }

    fn ids_in_bbox(layer: &GpkgLayer, bbox: [f64; 4]) -> Result<Vec<i64>> {
        let ids: Vec<i64> = layer
            .features_in_bbox(bbox)?
            .iter()
            .map(|f| f.id())
            .collect();

        // for_each_feature_in_bbox() visits the same features.
        let mut visited = Vec::new();
        layer.for_each_feature_in_bbox(bbox, |feature| {
            visited.push(feature.id());
            Ok(())
        })?;
        assert_eq!(visited, ids);

        Ok(ids)
    }

    /// The corner of the first sample, which only touches the box.
    const TOUCHING_FIRST_SAMPLE: [f64; 4] = [0.05, -35.0, 0.05, -35.0];

    const SAMPLE_BBOXES: [[f64; 4]; 6] = [
        [10.0, -20.0, 30.0, 0.0],
        [0.0, -35.0, 100.0, 35.0],
        [-1000.0, -1000.0, 1000.0, 1000.0],
        TOUCHING_FIRST_SAMPLE,
        [500.0, 500.0, 600.0, 600.0],
        // Inverted.
        [30.0, 0.0, 10.0, -20.0],
    ];

    fn drop_spatial_index(layer: &GpkgLayer) -> Result<()> {
        crate::rtree::drop_rtree_triggers(&layer.conn, &layer.layer_name, &layer.geometry_column)?;
        layer
            .conn
            .execute_batch(&crate::ogc_sql::gpkg_rtree_drop_sql(
                &layer.layer_name,
                &layer.geometry_column,
            ))?;
        Ok(())
    }

    #[test]
    fn features_in_bbox_returns_the_features_that_intersect() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_layer_of_any_geometry(&gpkg, "points")?;
        insert_samples(&layer, 0..500)?;
        layer.insert(None::<Point>, params![])?;

        let check_all = || -> Result<()> {
            for bbox in SAMPLE_BBOXES {
                let expected = expected_ids_in_bbox(0..500, bbox);
                assert_eq!(ids_in_bbox(&layer, bbox)?, expected, "{bbox:?}");
            }
            assert_eq!(ids_in_bbox(&layer, TOUCHING_FIRST_SAMPLE)?, [1]);
            assert!(ids_in_bbox(&layer, [f64::NAN, -35.0, 100.0, 35.0])?.is_empty());
            Ok(())
        };

        // The samples make a real test: one box has some of them, but not most.
        let found = expected_ids_in_bbox(0..500, SAMPLE_BBOXES[0]).len();
        assert!((1..400).contains(&found), "{found}");

        check_all()?;
        // The same without the spatial index.
        drop_spatial_index(&layer)?;
        check_all()
    }

    #[test]
    fn features_in_bbox_returns_nothing_for_inverted_box() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_layer_of_any_geometry(&gpkg, "lines")?;
        // The bounding box of this line contains all the boxes below.
        layer.insert(
            LineString::from(vec![(0.0, -30.0), (40.0, 10.0)]),
            params![],
        )?;

        let check_all = || -> Result<()> {
            assert_eq!(ids_in_bbox(&layer, [10.0, -20.0, 30.0, 0.0])?, [1]);
            // Inverted in x and y, in x only, and in y only.
            assert!(ids_in_bbox(&layer, [30.0, 0.0, 10.0, -20.0])?.is_empty());
            assert!(ids_in_bbox(&layer, [30.0, -20.0, 10.0, 0.0])?.is_empty());
            assert!(ids_in_bbox(&layer, [10.0, 0.0, 30.0, -20.0])?.is_empty());
            Ok(())
        };
        check_all()?;
        drop_spatial_index(&layer)?;
        check_all()
    }

    #[test]
    fn features_in_bbox_scans_if_only_the_triggers_of_the_index_are_left() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_layer_of_any_geometry(&gpkg, "points")?;
        insert_samples(&layer, 0..100)?;
        layer.conn.execute_batch("DROP TABLE rtree_points_geom")?;

        let bbox = SAMPLE_BBOXES[0];
        assert_eq!(
            ids_in_bbox(&layer, bbox)?,
            expected_ids_in_bbox(0..100, bbox)
        );

        Ok(())
    }

    #[test]
    fn features_in_bbox_is_exact() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_layer_of_any_geometry(&gpkg, "points")?;
        // 0.1 is rounded down to about 0.09999999 in the R-tree.
        layer.insert(Point::new(0.1, 0.1), params![])?;

        let just_below = [0.0, 0.0, 0.099999999, 1.0];
        assert_eq!(rtree_window(&layer, [0.0, 0.099999999, 0.0, 1.0])?, [1]);
        assert!(ids_in_bbox(&layer, just_below)?.is_empty());
        assert_eq!(ids_in_bbox(&layer, [0.0, 0.0, 0.1, 1.0])?, [1]);

        Ok(())
    }

    #[test]
    fn features_in_bbox_returns_properties() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = gpkg.create_layer(
            "weird \"name\"",
            "the geom",
            GeometryType::Point,
            DimensionSpec::xy(),
            4326,
            &[ColumnSpec {
                name: "name".to_string(),
                column_type: ColumnType::Varchar,
            }],
        )?;
        layer.insert(Point::new(1.0, 1.0), params!["a"])?;
        layer.insert(Point::new(5.0, 5.0), params!["b"])?;
        layer.insert(Point::new(2.0, 2.0), params!["c"])?;

        let features = layer.features_in_bbox([0.0, 0.0, 3.0, 3.0])?;
        let names: Vec<String> = features
            .iter()
            .map(|f| f.property("name").expect("name").try_into())
            .collect::<Result<_>>()?;
        assert_eq!(names, ["a", "c"]);
        assert_eq!(features[1].id(), 3);
        let mut expected = Vec::new();
        wkb::writer::write_geometry(&mut expected, &Point::new(2.0, 2.0), &Default::default())?;
        assert_eq!(features[1].geometry()?.buf(), expected);

        Ok(())
    }

    #[test]
    fn features_in_bbox_uses_the_spatial_index() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_layer_of_any_geometry(&gpkg, "points")?;
        let plan = |layer: &GpkgLayer| -> Result<Vec<String>> {
            let sql = layer.reader().select_in_bbox_sql()?;
            Ok(layer
                .conn
                .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                .query_map([0.0; 4], |row| row.get("detail"))?
                .collect::<rusqlite::Result<_>>()?)
        };

        let with_index = plan(&layer)?;
        assert!(
            with_index
                .iter()
                .any(|d| d.contains("rtree_points_geom VIRTUAL TABLE INDEX"))
                && with_index
                    .iter()
                    .any(|d| d == "SEARCH points USING INTEGER PRIMARY KEY (rowid=?)")
                && !with_index.iter().any(|d| d.starts_with("SCAN points")),
            "{with_index:?}"
        );

        drop_spatial_index(&layer)?;
        assert_eq!(plan(&layer)?, ["SCAN points"]);

        Ok(())
    }

    #[test]
    fn features_in_bbox_does_not_use_stale_index_in_bulk_write() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_layer_of_any_geometry(&gpkg, "points")?;
        let bbox = SAMPLE_BBOXES[0];
        let expected = expected_ids_in_bbox(0..200, bbox);
        layer.bulk_write(|| {
            insert_samples(&layer, 0..200)?;
            assert_eq!(ids_in_bbox(&layer, bbox)?, expected);
            Ok(())
        })?;
        assert_eq!(ids_in_bbox(&layer, bbox)?, expected);

        Ok(())
    }

    #[test]
    fn features_in_bbox_on_geopackage_written_by_gdal() -> Result<()> {
        let gpkg = Gpkg::open_read_only(generated_gpkg_path())?;
        for layer_name in gpkg.list_layers()? {
            let layer = gpkg.get_layer(&layer_name)?;
            let features = layer.features()?;
            assert_eq!(
                layer.feature_count()?,
                features.len() as u64,
                "{layer_name}"
            );

            // Every feature that has a geometry is within the extent.
            let with_geometry = features
                .iter()
                .filter(|f| {
                    f.geometry()
                        .is_ok_and(|g| crate::bounds::Bounds::from_geometry(&g).is_some())
                })
                .count();
            let in_extent = match layer.extent()? {
                Some(extent) => layer.features_in_bbox(extent)?.len(),
                None => 0,
            };
            assert_eq!(in_extent, with_geometry, "{layer_name}");
        }

        Ok(())
    }

    #[test]
    fn counts_features_and_computes_extent() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_layer_of_any_geometry(&gpkg, "points")?;
        assert_eq!(layer.feature_count()?, 0);
        assert_eq!(layer.extent()?, None);

        // Neither of these has bounds.
        layer.insert(None::<Point>, params![])?;
        layer.insert(LineString::<f64>::new(Vec::new()), params![])?;
        assert_eq!(layer.feature_count()?, 2);
        assert_eq!(layer.extent()?, None);

        layer.insert(Point::new(0.1, -2.5), params![])?;
        assert_eq!(layer.extent()?, Some([0.1, -2.5, 0.1, -2.5]));

        layer.insert(
            LineString::from(vec![(-7.3, 4.0), (3.0, 1.0), (1.0, 8.9)]),
            params![],
        )?;
        assert_eq!(layer.feature_count()?, 4);
        assert_eq!(layer.extent()?, Some([-7.3, -2.5, 3.0, 8.9]));

        // Within bulk_write(), too.
        layer.bulk_write(|| {
            layer.insert(Point::new(100.0, 0.0), params![])?;
            assert_eq!(layer.feature_count()?, 5);
            assert_eq!(layer.extent()?, Some([-7.3, -2.5, 100.0, 8.9]));
            Ok(())
        })?;

        layer.truncate()?;
        assert_eq!(layer.feature_count()?, 0);
        assert_eq!(layer.extent()?, None);

        Ok(())
    }

    #[test]
    fn bulk_write_that_cannot_be_committed_leaves_the_connection_usable() -> Result<()> {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("time")
            .as_nanos();
        let path = std::env::temp_dir().join(format!("rusqlite_gpkg_bulk_commit_{nanos}.gpkg"));
        std::fs::copy(generated_gpkg_path(), &path).expect("copy the file");

        let gpkg = Gpkg::open(&path)?;
        let layer = gpkg.get_layer("points")?;
        layer.conn.busy_timeout(std::time::Duration::ZERO)?;
        let triggers_before = triggers(&layer)?;
        let rows_before = rtree_rows(&layer)?;

        // Another connection in the middle of a read. With a rollback journal,
        // nothing can be committed until it is done.
        let reader = rusqlite::Connection::open(&path)?;
        let count = |conn: &rusqlite::Connection| -> rusqlite::Result<i64> {
            conn.query_row("SELECT count(*) FROM points", [], |row| row.get(0))
        };
        reader.execute_batch("PRAGMA journal_mode = DELETE; BEGIN")?;
        assert_eq!(count(&reader)?, 5);

        let insert = || {
            layer.insert(
                Point::new(1.0, 2.0),
                params!["bulk", 1_i64, 0.5_f64, true, "note"],
            )?;
            Ok(())
        };
        let is_busy = |result: &Result<()>| {
            matches!(
                result,
                Err(GpkgError::Sql(rusqlite::Error::SqliteFailure(error, _)))
                    if error.code == rusqlite::ErrorCode::DatabaseBusy
            )
        };
        let result = layer.bulk_write(insert);
        assert!(is_busy(&result), "{result:?}");
        let result = layer.rebuild_spatial_index();
        assert!(is_busy(&result), "{result:?}");

        // The transactions are over, and nothing of them is left.
        assert!(layer.conn.is_autocommit());
        assert_eq!(count(&layer.conn)?, 5);
        assert_eq!(triggers(&layer)?, triggers_before);
        assert_eq!(rtree_rows(&layer)?, rows_before);

        // Once the reader is done, what is written is committed as usual.
        reader.execute_batch("COMMIT")?;
        insert()?;
        assert_eq!(count(&reader)?, 6);
        layer.bulk_write(insert)?;
        layer.rebuild_spatial_index()?;
        assert!(layer.conn.is_autocommit());
        assert_eq!(count(&reader)?, 7);
        assert_eq!(rtree_rows(&layer)?.len(), 7);
        assert_eq!(rtreecheck(&layer)?, "ok");

        drop((layer, gpkg, reader));
        let _ = std::fs::remove_file(&path);
        Ok(())
    }

    #[test]
    fn bulk_write_and_rebuild_are_rejected_on_read_only() -> Result<()> {
        let gpkg = Gpkg::open_read_only(generated_gpkg_path())?;
        let layer = gpkg.get_layer("points")?;

        let mut called = false;
        let result = layer.bulk_write(|| {
            called = true;
            Ok(())
        });
        assert!(matches!(result, Err(GpkgError::ReadOnly)));
        assert!(!called);

        assert!(matches!(
            layer.rebuild_spatial_index(),
            Err(GpkgError::ReadOnly)
        ));

        Ok(())
    }

    const OLD: &str = "2000-01-01T00:00:00.000Z";

    /// Set `last_change` to a time in the past, to see whether it is updated.
    fn reset_last_change(layer: &GpkgLayer) -> Result<()> {
        let updated = layer.conn.execute(
            "UPDATE gpkg_contents SET last_change = ?1 WHERE table_name = ?2",
            [OLD, layer.layer_name()],
        )?;
        assert_eq!(updated, 1);
        Ok(())
    }

    /// Whether `last_change` was updated since `reset_last_change()`.
    fn is_last_change_updated(layer: &GpkgLayer) -> Result<bool> {
        // `last_change` must be in the format of the spec, and recent.
        let (last_change, is_recent): (String, bool) = layer.conn.query_row(
            "SELECT last_change,
               last_change = strftime('%Y-%m-%dT%H:%M:%fZ', last_change)
               AND abs(julianday('now') - julianday(last_change)) < 1
             FROM gpkg_contents WHERE table_name = ?1",
            [layer.layer_name()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        assert!(is_recent || last_change == OLD, "{last_change}");
        Ok(last_change != OLD)
    }

    fn recorded_extent(layer: &GpkgLayer) -> Result<Option<[f64; 4]>> {
        let extent: [Option<f64>; 4] = layer.conn.query_row(
            crate::ogc_sql::SQL_SELECT_GPKG_CONTENTS_EXTENT,
            [layer.layer_name()],
            |row| Ok([row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?]),
        )?;
        let known: Vec<f64> = extent.into_iter().flatten().collect();
        assert!(known.is_empty() || known.len() == 4, "{extent:?}");
        Ok(known.try_into().ok())
    }

    #[test]
    fn writes_update_extent_and_last_change() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_layer_of_any_geometry(&gpkg, "layer")?;
        let other = create_layer_of_any_geometry(&gpkg, "other")?;
        reset_last_change(&other)?;
        assert_eq!(recorded_extent(&layer)?, None);

        // Features without bounds change the layer, but not the extent.
        for geometry in [None, Some(Geometry::from(LineString::<f64>::new(vec![])))] {
            reset_last_change(&layer)?;
            layer.insert(geometry, params![])?;
            assert!(is_last_change_updated(&layer)?);
            assert_eq!(recorded_extent(&layer)?, None);
        }

        layer.insert(Point::new(0.1, 0.2), params![])?;
        assert_eq!(recorded_extent(&layer)?, Some([0.1, 0.2, 0.1, 0.2]));
        layer.insert(LineString::from(vec![(-1.0, 5.0), (3.0, 1.0)]), params![])?;
        assert_eq!(recorded_extent(&layer)?, Some([-1.0, 0.2, 3.0, 5.0]));
        layer.insert(None::<Point>, params![])?;
        assert_eq!(recorded_extent(&layer)?, Some([-1.0, 0.2, 3.0, 5.0]));
        // Only the side that is not NaN counts.
        layer.insert(Point::new(f64::NAN, -2.0), params![])?;
        assert_eq!(recorded_extent(&layer)?, Some([-1.0, -2.0, 3.0, 5.0]));
        assert_eq!(recorded_extent(&layer)?, layer.extent()?);

        // An update grows the extent, but doesn't shrink it.
        reset_last_change(&layer)?;
        layer.update(Point::new(10.0, 0.0), params![], 4)?;
        assert!(is_last_change_updated(&layer)?);
        assert_eq!(recorded_extent(&layer)?, Some([-1.0, -2.0, 10.0, 5.0]));

        // An update of a feature that doesn't exist changes nothing.
        reset_last_change(&layer)?;
        assert!(!layer.update(Point::new(99.0, 99.0), params![], 1000)?);
        assert!(!is_last_change_updated(&layer)?);
        assert_eq!(recorded_extent(&layer)?, Some([-1.0, -2.0, 10.0, 5.0]));

        // The rebuild makes the extent exact, which is not a change of the layer.
        layer.rebuild_spatial_index()?;
        assert_eq!(recorded_extent(&layer)?, Some([0.1, -2.0, 10.0, 0.2]));
        assert_eq!(recorded_extent(&layer)?, layer.extent()?);
        assert!(!is_last_change_updated(&layer)?);

        assert_eq!(layer.truncate()?, 6);
        assert_eq!(recorded_extent(&layer)?, None);
        assert!(is_last_change_updated(&layer)?);

        assert_eq!(recorded_extent(&other)?, None);
        assert!(!is_last_change_updated(&other)?);
        assert!(gpkg.conn.is_autocommit());
        Ok(())
    }

    #[test]
    fn deletes_one_feature() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_layer_of_any_geometry(&gpkg, "layer")?;
        layer.insert(Point::new(1.0, 2.0), params![])?;
        layer.insert(Point::new(5.0, 6.0), params![])?;
        layer.insert(None::<Point>, params![])?;

        reset_last_change(&layer)?;
        assert!(layer.delete(2)?);
        assert_eq!(feature_ids(&layer)?, [1, 3]);
        assert!(rtree_window(&layer, [5.0, 5.0, 6.0, 6.0])?.is_empty());
        assert_eq!(rtree_rows(&layer)?.len(), 1);
        assert_eq!(rtreecheck(&layer)?, "ok");
        assert!(is_last_change_updated(&layer)?);
        // The recorded extent doesn't shrink.
        assert_eq!(recorded_extent(&layer)?, Some([1.0, 2.0, 5.0, 6.0]));
        assert_eq!(layer.extent()?, Some([1.0, 2.0, 1.0, 2.0]));

        // Deleting a feature that doesn't exist changes nothing.
        reset_last_change(&layer)?;
        assert!(!layer.delete(2)?);
        assert!(!is_last_change_updated(&layer)?);

        // A feature without a geometry
        assert!(layer.delete(3)?);
        assert_eq!(feature_ids(&layer)?, [1]);
        assert!(gpkg.conn.is_autocommit());
        Ok(())
    }

    #[test]
    fn deletes_features_in_bulk_write() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_layer_of_any_geometry(&gpkg, "layer")?;
        for i in 1..=4 {
            layer.insert(Point::new(i as f64, 0.0), params![])?;
        }

        reset_last_change(&layer)?;
        layer.bulk_write(|| {
            assert!(layer.delete(1)?);
            assert!(!layer.delete(1)?);
            assert!(layer.delete(4)?);
            assert!(!is_last_change_updated(&layer)?);
            Ok(())
        })?;
        assert_eq!(feature_ids(&layer)?, [2, 3]);
        assert_eq!(rtree_rows(&layer)?.len(), 2);
        assert_eq!(rtreecheck(&layer)?, "ok");
        assert!(is_last_change_updated(&layer)?);
        // The rebuild makes the extent exact.
        assert_eq!(recorded_extent(&layer)?, Some([2.0, 0.0, 3.0, 0.0]));
        Ok(())
    }

    #[test]
    fn delete_is_rejected_on_read_only() -> Result<()> {
        let gpkg = Gpkg::open_read_only(generated_gpkg_path())?;
        let layer = gpkg.get_layer("points")?;
        assert!(matches!(layer.delete(1), Err(GpkgError::ReadOnly)));
        assert_eq!(layer.feature_count()?, 5);
        Ok(())
    }

    #[test]
    fn missing_extent_is_computed_from_all_features() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_layer_of_any_geometry(&gpkg, "layer")?;
        layer.insert(Point::new(1.0, 2.0), params![])?;
        layer.insert(Point::new(5.0, 6.0), params![])?;
        layer.set_recorded_extent(None)?;

        // This says nothing about the extent of the others.
        layer.insert(None::<Point>, params![])?;
        assert_eq!(recorded_extent(&layer)?, None);
        layer.insert(Point::new(3.0, 3.0), params![])?;
        assert_eq!(recorded_extent(&layer)?, Some([1.0, 2.0, 5.0, 6.0]));

        // A geometry that can't be read leaves the extent unknown, but doesn't
        // prevent the write.
        layer.set_recorded_extent(None)?;
        gpkg.conn.execute_batch(
            "DROP TRIGGER rtree_layer_geom_insert; INSERT INTO layer (geom) VALUES (x'00');",
        )?;
        layer.insert(Point::new(4.0, 4.0), params![])?;
        assert_eq!(recorded_extent(&layer)?, None);
        assert_eq!(layer.feature_count()?, 6);

        // The scan is not repeated on every write, whichever handle is used. So,
        // it's not noticed that the geometry is gone until the rebuild.
        gpkg.conn
            .execute_batch("DELETE FROM layer WHERE geom = x'00'")?;
        gpkg.get_layer("layer")?
            .insert(Point::new(4.0, 4.0), params![])?;
        assert_eq!(recorded_extent(&layer)?, None);
        layer.rebuild_spatial_index()?;
        assert_eq!(recorded_extent(&layer)?, Some([1.0, 2.0, 5.0, 6.0]));
        Ok(())
    }

    #[test]
    fn failed_write_leaves_extent_and_last_change() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_layer_of_any_geometry(&gpkg, "layer")?;
        layer.insert(Point::new(1.0, 1.0), params![])?;
        reset_last_change(&layer)?;

        let result: Result<()> = gpkg.transaction(|| {
            layer.insert(Point::new(2.0, 2.0), params![])?;
            Err(GpkgError::ReadOnly)
        });
        assert!(result.is_err());
        let result: Result<()> = layer.bulk_write(|| {
            layer.insert(Point::new(2.0, 2.0), params![])?;
            Err(GpkgError::ReadOnly)
        });
        assert!(result.is_err());
        assert_eq!(recorded_extent(&layer)?, Some([1.0, 1.0, 1.0, 1.0]));
        assert!(!is_last_change_updated(&layer)?);

        // Nothing is written or deleted if gpkg_contents can't be updated.
        gpkg.conn.execute_batch(
            "CREATE TEMP TRIGGER fails BEFORE UPDATE ON gpkg_contents
             BEGIN SELECT RAISE(ABORT, 'expected failure'); END",
        )?;
        assert!(layer.insert(Point::new(2.0, 2.0), params![]).is_err());
        assert!(layer.delete(1).is_err());
        assert_eq!(feature_ids(&layer)?, [1]);
        assert_eq!(rtree_rows(&layer)?.len(), 1);
        assert!(gpkg.conn.is_autocommit());
        gpkg.conn.execute_batch("DROP TRIGGER fails")?;

        // The failed `bulk_write()` doesn't keep the updates put off.
        layer.insert(Point::new(3.0, 3.0), params![])?;
        assert_eq!(recorded_extent(&layer)?, Some([1.0, 1.0, 3.0, 3.0]));
        assert!(is_last_change_updated(&layer)?);
        Ok(())
    }

    #[test]
    fn bulk_write_updates_extent_and_last_change() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_layer_of_any_geometry(&gpkg, "layer")?;
        let other = create_layer_of_any_geometry(&gpkg, "other")?;
        layer.insert(Point::new(100.0, 100.0), params![])?;
        reset_last_change(&layer)?;

        layer.bulk_write(|| {
            layer.update(Point::new(0.1, 0.2), params![], 1)?;
            // Nested, and through another handle.
            layer.bulk_write(|| layer.insert(Point::new(1.0, 7.0), params![]))?;
            layer.insert(Point::new(3.0, 4.0), params![])?;
            gpkg.get_layer("layer")?
                .insert(Point::new(5.0, 6.0), params![])?;
            // It is put off until the end.
            assert!(!is_last_change_updated(&layer)?);
            // Other layers are updated as usual.
            other.insert(Point::new(8.0, 9.0), params![])
        })?;
        assert!(is_last_change_updated(&layer)?);
        assert_eq!(recorded_extent(&layer)?, Some([0.1, 0.2, 5.0, 7.0]));
        assert_eq!(recorded_extent(&other)?, Some([8.0, 9.0, 8.0, 9.0]));

        layer.bulk_write(|| layer.truncate())?;
        assert_eq!(recorded_extent(&layer)?, None);

        // Without a spatial index, there is no rebuild to compute the extent.
        drop_spatial_index(&layer)?;
        layer.insert(Point::new(1.0, 2.0), params![])?;
        reset_last_change(&layer)?;
        layer.bulk_write(|| {
            layer.insert(Point::new(3.0, 4.0), params![])?;
            layer.bulk_write(|| layer.insert(Point::new(5.0, 0.0), params![]))?;
            assert!(!is_last_change_updated(&layer)?);
            Ok(())
        })?;
        assert!(is_last_change_updated(&layer)?);
        assert_eq!(recorded_extent(&layer)?, Some([1.0, 0.0, 5.0, 4.0]));

        // What was written before `truncate()` doesn't count.
        layer.bulk_write(|| {
            layer.insert(Point::new(99.0, 99.0), params![])?;
            layer.truncate()?;
            layer.insert(Point::new(1.0, 2.0), params![])
        })?;
        assert_eq!(recorded_extent(&layer)?, Some([1.0, 2.0, 1.0, 2.0]));
        Ok(())
    }

    #[test]
    fn extent_does_not_need_integer_primary_key() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        gpkg.conn.execute_batch(
            "CREATE TABLE pts (code TEXT PRIMARY KEY, geom POINT);
             INSERT INTO pts VALUES ('a', NULL), ('5', NULL);
             INSERT INTO gpkg_contents (table_name, data_type, identifier, srs_id)
             VALUES ('pts', 'features', 'pts', 4326);
             INSERT INTO gpkg_geometry_columns VALUES ('pts', 'geom', 'POINT', 4326, 0, 0);",
        )?;
        let layer = gpkg.get_layer("pts")?;

        // SQLite converts the ID to text, the type of the column.
        layer.update(Point::new(1.0, 2.0), params![], 5)?;
        assert_eq!(layer.extent()?, Some([1.0, 2.0, 1.0, 2.0]));
        assert_eq!(recorded_extent(&layer)?, Some([1.0, 2.0, 1.0, 2.0]));
        Ok(())
    }

    #[test]
    fn recorded_extent_leaves_out_infinite_coordinates() -> Result<()> {
        const INF: f64 = f64::INFINITY;
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_layer_of_any_geometry(&gpkg, "layer")?;

        layer.insert(Point::new(INF, INF), params![])?;
        assert_eq!(recorded_extent(&layer)?, None);
        // This computes the extent from both.
        layer.insert(Point::new(1.0, 2.0), params![])?;
        assert_eq!(recorded_extent(&layer)?, Some([1.0, 2.0, 1.0, 2.0]));

        // The finite sides count.
        layer.insert(LineString::from(vec![(0.0, 3.0), (INF, 5.0)]), params![])?;
        layer.insert(Point::new(-INF, 0.0), params![])?;
        let expected = Some([0.0, 0.0, 1.0, 5.0]);
        assert_eq!(recorded_extent(&layer)?, expected);

        layer.rebuild_spatial_index()?;
        assert_eq!(recorded_extent(&layer)?, expected);
        layer.bulk_write(|| layer.insert(Point::new(INF, 1.0), params![]))?;
        assert_eq!(recorded_extent(&layer)?, expected);
        drop_spatial_index(&layer)?;
        layer.bulk_write(|| layer.insert(Point::new(INF, 6.0), params![]))?;
        assert_eq!(recorded_extent(&layer)?, Some([0.0, 0.0, 1.0, 6.0]));

        assert_eq!(layer.extent()?, Some([-INF, 0.0, INF, INF]));
        Ok(())
    }

    #[test]
    fn new_layer_of_the_same_name_gets_extent() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_layer_of_any_geometry(&gpkg, "layer")?;
        drop_spatial_index(&layer)?;
        gpkg.conn
            .execute_batch("INSERT INTO layer (geom) VALUES (x'00')")?;
        layer.insert(Point::new(1.0, 1.0), params![])?;
        assert_eq!(recorded_extent(&layer)?, None);

        gpkg.delete_layer("layer")?;
        let layer = create_layer_of_any_geometry(&gpkg, "layer")?;
        layer.insert(Point::new(1.0, 2.0), params![])?;
        assert_eq!(recorded_extent(&layer)?, Some([1.0, 2.0, 1.0, 2.0]));
        Ok(())
    }

    #[test]
    fn writes_work_without_gpkg_contents() -> Result<()> {
        for sql in [
            "DROP TABLE gpkg_contents",
            // A view that can't be updated
            "ALTER TABLE gpkg_contents RENAME TO contents;
             CREATE VIEW gpkg_contents AS SELECT * FROM contents",
        ] {
            let gpkg = Gpkg::open_in_memory()?;
            create_layer_of_any_geometry(&gpkg, "layer")?;
            gpkg.conn
                .execute_batch(&format!("PRAGMA foreign_keys = OFF; {sql};"))?;
            let gpkg = Gpkg::from_bytes(gpkg.to_bytes()?)?;
            gpkg.conn.execute_batch("PRAGMA foreign_keys = OFF")?;

            let layer = gpkg.get_layer("layer")?;
            layer.insert(Point::new(1.0, 1.0), params![])?;
            layer.update(Point::new(2.0, 2.0), params![], 1)?;
            layer.bulk_write(|| layer.insert(Point::new(3.0, 3.0), params![]))?;
            layer.rebuild_spatial_index()?;
            assert_eq!(layer.extent()?, Some([2.0, 2.0, 3.0, 3.0]));
            assert!(layer.delete(1)?);
            assert_eq!(layer.truncate()?, 1);
        }
        Ok(())
    }
}
