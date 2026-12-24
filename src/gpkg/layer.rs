use crate::Value;
use crate::error::{GpkgError, Result};
use crate::ogc_sql::{sql_delete_all, sql_insert_row, sql_select_features, sql_update_row};
use crate::types::{ColumnSpec, DimensionSpec, GeometryTypeSpec, params_from_geom_and_properties};
use geo_traits::GeometryTrait;
use rusqlite::types::Type;
use std::collections::HashMap;
use std::rc::Rc;
use wkb::reader::Wkb;

use super::transaction::GpkgConnection;
use super::{GpkgFeature, geometry_to_gpkg_geometry, wkb_to_gpkg_geometry};

use crate::GpkgFeatureBatchIterator;

#[derive(Debug)]
/// A GeoPackage layer with geometry metadata and column specs.
pub struct GpkgLayer {
    pub(super) conn: Rc<GpkgConnection>,
    pub(super) is_read_only: bool,
    pub layer_name: String,
    pub geometry_column: String,
    pub primary_key_column: String,
    pub geometry_type: GeometryTypeSpec,
    pub geometry_dimension: DimensionSpec,
    pub srs_id: u32,
    pub property_columns: Vec<ColumnSpec>,
    pub(super) property_index_by_name: Rc<HashMap<String, usize>>,
    pub(super) insert_sql: String,
    pub(super) update_sql: String,
}

// When issueing the SELECT query, always place these columns first so that
// we don't need to find the positions every time.
const GEOMETRY_INDEX: usize = 0;
const PRIMARY_INDEX: usize = 1;

impl GpkgLayer {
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
    pub fn features(&self) -> Result<Vec<GpkgFeature>> {
        let columns = self.property_columns.iter().map(|spec| spec.name.as_str());
        let sql = sql_select_features(
            &self.layer_name,
            &self.geometry_column,
            &self.primary_key_column,
            columns,
            None,
        );

        let sql: &str = &sql;
        let mut stmt = self.conn.prepare(sql)?;
        let features = stmt
            .query_map([], |row| {
                row_to_feature(
                    row,
                    &self.property_columns,
                    &self.geometry_column,
                    &self.primary_key_column,
                    &self.property_index_by_name,
                )
            })?
            .collect::<rusqlite::Result<Vec<GpkgFeature>>>()?;

        Ok(features)
    }

    /// Return an iterator that yields features in batches.
    ///
    /// This is intended for large layers where allocating a single `Vec<GpkgFeature>`
    /// could be expensive. Each iterator item is a `Vec<GpkgFeature>` with up to
    /// `batch_size` features.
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
        let columns = self.property_columns.iter().map(|spec| spec.name.as_str());
        let sql = sql_select_features(
            &self.layer_name,
            &self.geometry_column,
            &self.primary_key_column,
            columns,
            Some(batch_size),
        );

        let stmt = self.conn.prepare(&sql)?;

        Ok(GpkgFeatureBatchIterator::new(stmt, self, batch_size))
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
        Ok(self.conn.execute(&sql, [])?)
    }

    /// Insert a feature with geometry and ordered property values.
    ///
    /// Example:
    /// ```no_run
    /// use geo_types::Point;
    /// use rusqlite_gpkg::{Gpkg, params};
    ///
    /// let gpkg = Gpkg::open("data/example.gpkg")?;
    /// let layer = gpkg.get_layer("points")?;
    ///
    /// layer.insert(Point::new(1.0, 2.0), params!["alpha", 1])?;
    /// # Ok::<(), rusqlite_gpkg::GpkgError>(())
    /// ```
    pub fn insert<'p, G, P>(&self, geometry: G, properties: P) -> Result<()>
    where
        G: GeometryTrait<T = f64>,
        P: IntoIterator<Item = &'p Value>,
    {
        self.write_row(properties, None, || {
            geometry_to_gpkg_geometry(&geometry, self.srs_id)
        })
    }

    /// Insert a feature with WKB geometry and ordered property values.
    ///
    /// [`insert`][Self::insert] also accepts [`Wkb`], but encodes the geometry
    /// again. This method stores the WKB bytes as they are, after the GeoPackage
    /// header, so it is faster, especially for large geometries. The byte order
    /// of the WKB is kept.
    ///
    /// EWKB (the PostGIS variant) is accepted, too, but it is converted to ISO
    /// WKB, because GeoPackage doesn't allow EWKB. An SRID in EWKB is ignored;
    /// as with `insert()`, the geometry must be in the layer's spatial reference
    /// system.
    ///
    /// This fails with [`GpkgError::UnsupportedGeometryType`] if the WKB contains
    /// a type that [`Wkb`] can't read, such as a curve. [`Wkb::try_new`] itself
    /// doesn't reject such a type.
    ///
    /// Example:
    /// ```no_run
    /// use rusqlite_gpkg::{Gpkg, Wkb, params};
    ///
    /// # let wkb_bytes: Vec<u8> = Vec::new();
    /// let gpkg = Gpkg::open("data/example.gpkg")?;
    /// let layer = gpkg.get_layer("points")?;
    ///
    /// let wkb = Wkb::try_new(&wkb_bytes)?;
    /// layer.insert_wkb(&wkb, params!["alpha", 1])?;
    /// # Ok::<(), rusqlite_gpkg::GpkgError>(())
    /// ```
    pub fn insert_wkb<'p, P>(&self, wkb: &Wkb<'_>, properties: P) -> Result<()>
    where
        P: IntoIterator<Item = &'p Value>,
    {
        self.write_row(properties, None, || wkb_to_gpkg_geometry(wkb, self.srs_id))
    }

    /// Update the feature with geometry and ordered property values.
    ///
    /// Example:
    /// ```no_run
    /// use geo_types::Point;
    /// use rusqlite_gpkg::{Gpkg, params};
    ///
    /// let gpkg = Gpkg::open("data/example.gpkg")?;
    /// let layer = gpkg.get_layer("points")?;
    /// layer.update(Point::new(3.0, 4.0), params!["beta", false], 1)?;
    /// # Ok::<(), rusqlite_gpkg::GpkgError>(())
    /// ```
    pub fn update<'p, G, P>(&self, geometry: G, properties: P, id: i64) -> Result<()>
    where
        G: GeometryTrait<T = f64>,
        P: IntoIterator<Item = &'p Value>,
    {
        self.write_row(properties, Some(id), || {
            geometry_to_gpkg_geometry(&geometry, self.srs_id)
        })
    }

    /// Update the feature with WKB geometry and ordered property values.
    ///
    /// The WKB is handled in the same way as [`insert_wkb`][Self::insert_wkb].
    ///
    /// Example:
    /// ```no_run
    /// use rusqlite_gpkg::{Gpkg, Wkb, params};
    ///
    /// # let wkb_bytes: Vec<u8> = Vec::new();
    /// let gpkg = Gpkg::open("data/example.gpkg")?;
    /// let layer = gpkg.get_layer("points")?;
    ///
    /// let wkb = Wkb::try_new(&wkb_bytes)?;
    /// layer.update_wkb(&wkb, params!["beta", false], 1)?;
    /// # Ok::<(), rusqlite_gpkg::GpkgError>(())
    /// ```
    pub fn update_wkb<'p, P>(&self, wkb: &Wkb<'_>, properties: P, id: i64) -> Result<()>
    where
        P: IntoIterator<Item = &'p Value>,
    {
        self.write_row(properties, Some(id), || {
            wkb_to_gpkg_geometry(wkb, self.srs_id)
        })
    }

    /// Update the feature if `id` is given; otherwise, insert a new one.
    /// `encode_geometry` is called only after the other arguments are checked.
    fn write_row<'p, P>(
        &self,
        properties: P,
        id: Option<i64>,
        encode_geometry: impl FnOnce() -> Result<Vec<u8>>,
    ) -> Result<()>
    where
        P: IntoIterator<Item = &'p Value>,
    {
        let properties: Vec<&Value> = properties.into_iter().collect();
        let expected = self.property_columns.len();
        let got = properties.len();
        if expected != got {
            return Err(GpkgError::InvalidPropertyCount { expected, got });
        }

        self.ensure_writable()?;

        let sql = match id {
            Some(_) => &self.update_sql,
            None => &self.insert_sql,
        };
        let params = params_from_geom_and_properties(encode_geometry()?, properties, id);
        let mut stmt = self.conn.prepare_cached(sql)?;
        stmt.execute(params)?;
        Ok(())
    }

    fn ensure_writable(&self) -> Result<()> {
        self.conn.ensure_writable(self.is_read_only)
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

    pub(crate) fn build_property_index_by_name(
        property_columns: &[ColumnSpec],
    ) -> HashMap<String, usize> {
        let mut property_index_by_name = HashMap::with_capacity(property_columns.len());
        for (idx, column) in property_columns.iter().enumerate() {
            property_index_by_name.insert(column.name.clone(), idx);
        }
        property_index_by_name
    }
}

pub(crate) fn row_to_feature(
    row: &rusqlite::Row<'_>,
    property_columns: &[ColumnSpec],
    geometry_column: &str,
    primary_key_column: &str,
    property_index_by_name: &Rc<HashMap<String, usize>>,
) -> std::result::Result<GpkgFeature, rusqlite::Error> {
    let mut id: Option<i64> = None;
    let mut geometry: Option<Vec<u8>> = None;
    let mut properties = Vec::with_capacity(property_columns.len());
    let row_len = property_columns.len() + 2;

    for idx in 0..row_len {
        let value_ref = row.get_ref(idx)?;
        let value = Value::from(value_ref);
        let name = if idx == GEOMETRY_INDEX {
            geometry_column
        } else if idx == PRIMARY_INDEX {
            primary_key_column
        } else {
            property_columns[idx - 2].name.as_str()
        };

        if idx == GEOMETRY_INDEX {
            match value {
                Value::Blob(bytes) => geometry = Some(bytes),
                Value::Null => geometry = None,
                _ => {
                    return Err(rusqlite::Error::InvalidColumnType(
                        idx,
                        name.to_string(),
                        value_ref.data_type(),
                    ));
                }
            }
        } else if idx == PRIMARY_INDEX {
            match &value {
                Value::Integer(value) => id = Some(*value),
                _ => {
                    return Err(rusqlite::Error::InvalidColumnType(
                        idx,
                        name.to_string(),
                        value_ref.data_type(),
                    ));
                }
            }
        } else {
            properties.push(value);
        }
    }

    let id = id.ok_or_else(|| {
        rusqlite::Error::InvalidColumnType(
            PRIMARY_INDEX,
            primary_key_column.to_string(),
            Type::Null,
        )
    })?;

    Ok(GpkgFeature {
        id,
        geometry,
        properties,
        property_index_by_name: property_index_by_name.clone(),
    })
}

#[cfg(test)]
pub(super) mod tests {
    use crate::GpkgError;
    use crate::Result;
    use crate::Value;
    use crate::conversions::geometry_type_to_str;
    use crate::gpkg::Gpkg;
    use crate::params;
    use crate::types::{ColumnSpec, ColumnType, DimensionSpec};
    use geo_traits::GeometryTrait;
    use geo_types::{
        Geometry, GeometryCollection, LineString, MultiLineString, MultiPoint, MultiPolygon, Point,
        Polygon,
    };
    use std::str::FromStr;
    use wkb::reader::{Dimension, GeometryType, Wkb};
    use wkt::Wkt;

    fn generated_gpkg_path() -> &'static str {
        "src/test/test_generated.gpkg"
    }

    fn gpkg_blob_from_geometry<G: GeometryTrait<T = f64>>(
        geometry: G,
        srs_id: u32,
    ) -> Result<Vec<u8>> {
        let mut buf = Vec::new();
        wkb::writer::write_geometry(&mut buf, &geometry, &Default::default())?;
        let wkb = Wkb::try_new(&buf)?;
        super::super::wkb_to_gpkg_geometry(&wkb, srs_id)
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
        assert_eq!(active, true);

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
            geometry_type_name,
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
        layer.insert(point_a, params![name_a, value_a])?;
        let id = layer.conn.last_insert_rowid();

        let point_b = Point::new(4.0, 5.0);
        let name_b = "beta".to_string();
        let value_b = 9_i64;
        layer.update(point_b, params![name_b, value_b], id)?;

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
        layer.insert(point_a, std::iter::empty::<&Value>())?;
        let id = layer.conn.last_insert_rowid();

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

    fn stored_geometries(layer: &crate::GpkgLayer) -> Result<Vec<Vec<u8>>> {
        let mut stmt = layer
            .conn
            .prepare(r#"SELECT "geom" FROM "points" ORDER BY "fid""#)?;
        let blobs = stmt.query_map([], |row| row.get(0))?;
        Ok(blobs.collect::<rusqlite::Result<_>>()?)
    }

    #[test]
    fn insert_wkb_and_update_wkb_store_the_same_as_insert() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_points(&gpkg, "points")?;

        let mut buf = Vec::new();
        wkb::writer::write_geometry(&mut buf, &Point::new(1.0, 2.0), &Default::default())?;
        let wkb = Wkb::try_new(&buf)?;

        layer.insert(Point::new(1.0, 2.0), params![1])?;
        layer.insert_wkb(&wkb, params![2])?;
        layer.insert(Point::new(9.0, 9.0), params![3])?;
        layer.update_wkb(&wkb, params![4], 3)?;

        let blobs = stored_geometries(&layer)?;
        assert_eq!(blobs[0], blobs[1]);
        assert_eq!(blobs[0], blobs[2]);

        let features = layer.features()?;
        assert_eq!(features[1].property("value"), Some(Value::Integer(2)));
        assert_eq!(features[2].property("value"), Some(Value::Integer(4)));

        // The spatial index is updated, too.
        let indexed: i64 = layer.conn.query_row(
            "SELECT count(*) FROM rtree_points_geom WHERE minx = 1 AND maxy = 2",
            [],
            |row| row.get(0),
        )?;
        assert_eq!(indexed, 3);
        Ok(())
    }

    #[test]
    fn insert_wkb_keeps_big_endian_wkb() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_points(&gpkg, "points")?;

        let mut buf = Vec::new();
        let options = wkb::writer::WriteOptions {
            endianness: wkb::Endianness::BigEndian,
        };
        wkb::writer::write_geometry(&mut buf, &Point::new(1.0, 2.0), &options)?;
        layer.insert_wkb(&Wkb::try_new(&buf)?, params![1])?;

        assert_eq!(&stored_geometries(&layer)?[0][8..], buf.as_slice());
        let features = layer.features()?;
        let geom = features[0].geometry()?;
        let mut wkt = String::new();
        wkt::to_wkt::write_geometry(&mut wkt, &geom).expect("valid WKT");
        assert_eq!(wkt, "POINT(1 2)");
        Ok(())
    }

    #[test]
    fn insert_wkb_converts_ewkb_to_iso_wkb() -> Result<()> {
        // (type code with EWKB flags, coordinates, the same geometry in WKT)
        let cases = [
            (0x2000_0001_u32, vec![1.0, 2.0], "POINT (1 2)"),
            (0x8000_0001, vec![1.0, 2.0, 3.0], "POINT Z (1 2 3)"),
            (0x4000_0001, vec![1.0, 2.0, 4.0], "POINT M (1 2 4)"),
            (0xE000_0001, vec![1.0, 2.0, 3.0, 4.0], "POINT ZM (1 2 3 4)"),
        ];
        for (code, coords, expected) in cases {
            for little_endian in [true, false] {
                let u32_bytes = |v: u32| match little_endian {
                    true => v.to_le_bytes(),
                    false => v.to_be_bytes(),
                };
                let mut buf = vec![u8::from(little_endian)];
                buf.extend_from_slice(&u32_bytes(code));
                if code & 0x2000_0000 != 0 {
                    buf.extend_from_slice(&u32_bytes(3857));
                }
                for v in &coords {
                    buf.extend_from_slice(&match little_endian {
                        true => f64::to_le_bytes(*v),
                        false => f64::to_be_bytes(*v),
                    });
                }

                let gpkg = Gpkg::open_in_memory()?;
                let layer = create_points(&gpkg, "points")?;
                layer.insert_wkb(&Wkb::try_new(&buf)?, params![1])?;

                let expected = Wkt::<f64>::from_str(expected).expect("valid WKT");
                assert_eq!(
                    stored_geometries(&layer)?[0],
                    gpkg_blob_from_geometry(expected, 4326)?,
                    "code: {code:x}, little endian: {little_endian}"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn insert_wkb_and_update_wkb_report_errors() -> Result<()> {
        let mut buf = Vec::new();
        wkb::writer::write_geometry(&mut buf, &Point::new(1.0, 2.0), &Default::default())?;
        let wkb = Wkb::try_new(&buf)?;

        let gpkg = Gpkg::open_in_memory()?;
        let layer = create_points(&gpkg, "points")?;
        for result in [
            layer.insert_wkb(&wkb, params![1, 2]),
            layer.update_wkb(&wkb, params![1, 2], 1),
        ] {
            assert!(matches!(
                result,
                Err(GpkgError::InvalidPropertyCount {
                    expected: 1,
                    got: 2
                })
            ));
        }

        let gpkg = Gpkg::open_read_only(generated_gpkg_path())?;
        let layer = gpkg.get_layer("points")?;
        let properties = vec![Value::Null; layer.property_columns.len()];
        for result in [
            layer.insert_wkb(&wkb, &properties),
            layer.update_wkb(&wkb, &properties, 1),
        ] {
            assert!(matches!(result, Err(GpkgError::ReadOnly)));
        }
        Ok(())
    }
}
