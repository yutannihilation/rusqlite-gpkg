use crate::conversions::{
    column_type_from_str, column_type_to_str, geometry_type_from_str, geometry_type_to_str,
};
use crate::error::{GpkgError, Result};
use crate::ogc_sql::{
    EXTENSION_ZOOM_OTHER, SQL_DELETE_GPKG_EXTENSIONS_OF_RELATIONS,
    SQL_DELETE_GPKG_EXTENSIONS_OF_UNUSED_RELATED_TABLES, SQL_DELETE_GPKG_METADATA,
    SQL_DELETE_GPKGEXT_RELATIONS, SQL_INSERT_GPKG_CONTENTS, SQL_INSERT_GPKG_CONTENTS_ATTRIBUTES,
    SQL_INSERT_GPKG_CONTENTS_TILES, SQL_INSERT_GPKG_GEOMETRY_COLUMNS, SQL_INSERT_GPKG_TILE_MATRIX,
    SQL_INSERT_GPKG_TILE_MATRIX_SET, SQL_LIST_ATTRIBUTE_TABLES, SQL_LIST_LAYERS,
    SQL_LIST_TILE_PYRAMIDS, SQL_PRIMARY_KEY_SOURCE, SQL_RTREE_TRIGGER_EXISTS,
    SQL_SELECT_GEOMETRY_COLUMN_META, SQL_SELECT_GPKG_METADATA_ONLY_OF_TABLE,
    SQL_SELECT_GPKG_TILE_MATRIX, SQL_SELECT_GPKG_TILE_MATRIX_SET, SQL_SELECT_REGISTERED_TABLE,
    SQL_TABLE_COLUMNS, ensure_tile_metadata_tables, execute_rtree_sqls, gpkg_rtree_drop_sql,
    initialize_gpkg, initialize_gpkg_if_empty, is_view, register_extension, rtree_name,
    sql_create_table, sql_create_tile_pyramid_table, sql_create_tile_pyramid_triggers,
    sql_delete_rows_of_table, sql_drop_table, table_exists,
};
#[cfg(feature = "arrow")]
use crate::ogc_sql::{SQL_INSERT_EPSG_SRS_WITH_WKT2, ensure_crs_wkt_extension};
use crate::sql_functions::register_spatial_functions;
use crate::types::{
    ColumnSpec, ColumnType, DimensionSpec, GeometryTypeSpec, TileMatrix, TileMatrixSet,
    property_index_by_name,
};
#[cfg(all(target_family = "wasm", target_os = "unknown"))]
use crate::vfs::{HybridVfsBuilder, SetLen};
use rusqlite::OpenFlags;
use rusqlite::OptionalExtension;
use std::path::Path;
use std::rc::Rc;

use super::attribute_table::GpkgAttributeTable;
use super::contents::ContentsState;
use super::layer::GpkgLayer;
use super::primary_key::{InsertStatement, PrimaryKeySource};
use super::tile_pyramid::{GpkgTilePyramid, has_other_zoom_intervals, validate_tile_matrix_set};
use super::transaction::Transaction;

#[derive(Debug)]
/// GeoPackage connection wrapper for reading (and later writing) layers.
pub struct Gpkg {
    pub(crate) conn: Rc<rusqlite::Connection>,
    pub(crate) read_only: bool,
    /// Shared with the layers, like the connection.
    contents_state: ContentsState,
}

#[cfg(not(all(target_family = "wasm", target_os = "unknown")))]
fn rusqlite_open_path<P: AsRef<Path>>(
    path: P,
    flags: rusqlite::OpenFlags,
) -> rusqlite::Result<rusqlite::Connection> {
    rusqlite::Connection::open_with_flags(path, flags)
}

// Use OPFS. cf. https://github.com/Spxg/sqlite-wasm-rs/issues/24
#[cfg(all(target_family = "wasm", target_os = "unknown"))]
fn rusqlite_open_path<P: AsRef<Path>>(
    path: P,
    flags: rusqlite::OpenFlags,
) -> rusqlite::Result<rusqlite::Connection> {
    rusqlite::Connection::open_with_flags_and_vfs(path, flags, "opfs-sahpool")
}

#[cfg(all(target_family = "wasm", target_os = "unknown"))]
fn rusqlite_open_path_with_vfs<P: AsRef<Path>>(
    path: P,
    flags: rusqlite::OpenFlags,
    vfs_name: &str,
) -> rusqlite::Result<rusqlite::Connection> {
    rusqlite::Connection::open_with_flags_and_vfs(path, flags, vfs_name)
}

impl Gpkg {
    pub(crate) fn new_from_conn(conn: Rc<rusqlite::Connection>, read_only: bool) -> Result<Self> {
        register_spatial_functions(&conn)?;
        Ok(Self {
            conn,
            read_only,
            contents_state: ContentsState::default(),
        })
    }

    /// Open a GeoPackage in read-only mode.
    ///
    /// Example:
    /// ```no_run
    /// use rusqlite_gpkg::Gpkg;
    ///
    /// let gpkg = Gpkg::open_read_only("data/example.gpkg")?;
    /// # Ok::<(), rusqlite_gpkg::GpkgError>(())
    /// ```
    pub fn open_read_only<P: AsRef<Path>>(path: P) -> Result<Self> {
        // Without NO_MUTEX, SQLite takes a mutex on every step and column access.
        // It is not needed, as `rusqlite::Connection` is not `Sync`.
        let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let conn = rusqlite_open_path(path, flags)?;
        Self::new_from_conn(Rc::new(conn), true)
    }

    /// Open a new or existing GeoPackage in read-write mode.
    ///
    /// If the file does not exist, or is an empty database (e.g. a file of zero
    /// bytes), the GeoPackage tables are created. If it is an SQLite database
    /// with other content, this returns [`GpkgError::NotAGeoPackage`] and leaves
    /// the file unchanged.
    ///
    /// On `wasm32-unknown-unknown`, don't open a file that is already open. The
    /// `opfs-sahpool` VFS does not lock files, so two connections can overwrite
    /// each other's changes. Note that a layer or a table keeps the connection
    /// open after the `Gpkg` is dropped.
    ///
    /// Example:
    /// ```no_run
    /// use rusqlite_gpkg::Gpkg;
    ///
    /// let gpkg = Gpkg::open("data/example.gpkg")?;
    /// # Ok::<(), rusqlite_gpkg::GpkgError>(())
    /// ```
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self> {
        let conn = rusqlite_open_path(path, rusqlite::OpenFlags::default())?;

        initialize_gpkg_if_empty(&conn)?;

        Self::new_from_conn(Rc::new(conn), false)
    }

    /// Open a new or existing GeoPackage in read-write mode with an explicit VFS.
    ///
    /// This is available only on `wasm32-unknown-unknown`, where custom SQLite VFS usage is
    /// required (for example, a user-registered hybrid VFS).
    #[cfg(all(target_family = "wasm", target_os = "unknown"))]
    pub(crate) fn open_with_vfs<P: AsRef<Path>>(path: P, vfs_name: &str) -> Result<Self> {
        let conn = rusqlite_open_path_with_vfs(path, rusqlite::OpenFlags::default(), vfs_name)?;

        initialize_gpkg_if_empty(&conn)?;

        Self::new_from_conn(Rc::new(conn), false)
    }

    /// Open a new or existing GeoPackage in read-write mode with a custom writer.
    ///
    /// This is available only on `wasm32-unknown-unknown`. It uses the Hybrid VFS internally
    /// and reuses a default VFS registration across calls.
    ///
    /// The writer must implement `Seek` because SQLite writes pages at arbitrary
    /// offsets (page splits, journal replay, etc.) — a stream-only writer would
    /// receive pages in write-order and produce a corrupt file. It must also implement
    /// [`SetLen`], because SQLite can shrink the database.
    ///
    /// What the writer already contains is discarded.
    ///
    /// A full copy of the database is also kept in memory, because SQLite reads it back and
    /// the writer cannot be read. So, the memory use grows with the size of the database, even
    /// if the writer stores it in a file (e.g. on OPFS). When there is no memory left for the
    /// copy, writes return [`GpkgError::Sql`] with the SQLite error code `SQLITE_NOMEM`.
    ///
    /// The writer is flushed and dropped, and the copy is freed, when the database is closed,
    /// i.e. when the `Gpkg` and its layers and tables are all dropped. So, a writer can release
    /// its resource (e.g. close an OPFS sync access handle) in its `Drop`. The writer is also
    /// dropped if this method fails. An error of this last flush cannot be reported, but SQLite
    /// also flushes the writer on every commit, and reports the errors of that.
    #[cfg(all(target_family = "wasm", target_os = "unknown"))]
    #[cfg_attr(docsrs, doc(cfg(all(target_family = "wasm", target_os = "unknown"))))]
    pub fn open_with_writer<P: AsRef<Path>, W: SetLen + 'static>(
        path: P,
        writer: W,
    ) -> Result<Self> {
        HybridVfsBuilder::new(writer).open_gpkg(path)
    }

    /// Create a new GeoPackage in memory.
    ///
    /// Example:
    /// ```no_run
    /// use rusqlite_gpkg::Gpkg;
    ///
    /// let gpkg = Gpkg::open_in_memory()?;
    /// # Ok::<(), rusqlite_gpkg::GpkgError>(())
    /// ```
    pub fn open_in_memory() -> Result<Self> {
        let conn = rusqlite::Connection::open_in_memory()?;

        initialize_gpkg(&conn)?;

        Self::new_from_conn(Rc::new(conn), false)
    }

    /// Expert-only: register a spatial reference system in gpkg_spatial_ref_sys.
    ///
    /// GeoPackage layers must reference a valid `srs_id` that already exists in
    /// `gpkg_spatial_ref_sys`. The GeoPackage spec requires a full SRS definition
    /// (notably the WKT `definition` and descriptive metadata). In practice, this
    /// data is often sourced from an external authority like EPSG, but this crate
    /// does not bundle or generate that catalog. As a result, callers must insert
    /// SRS entries themselves before creating layers, which is why this low-level
    /// helper exists. The exception is `ArrowGpkgWriter`, which registers known EPSG
    /// codes by itself, with WKT2 only.
    ///
    /// This method performs a direct insert with all required columns and does
    /// no validation of the WKT or authority fields. Use only if you understand
    /// the GeoPackage SRS requirements and have authoritative metadata.
    ///
    /// Example: register EPSG:3857 (Web Mercator / Pseudo-Mercator).
    /// ```no_run
    /// # use rusqlite_gpkg::Gpkg;
    /// let gpkg = Gpkg::open_in_memory().expect("new gpkg");
    /// let definition = r#"PROJCS["WGS 84 / Pseudo-Mercator",GEOGCS["WGS 84",DATUM["WGS_1984",SPHEROID["WGS 84",6378137,298.257223563,AUTHORITY["EPSG","7030"]],AUTHORITY["EPSG","6326"]],PRIMEM["Greenwich",0,AUTHORITY["EPSG","8901"]],UNIT["degree",0.0174532925199433,AUTHORITY["EPSG","9122"]],AUTHORITY["EPSG","4326"]],PROJECTION["Mercator_1SP"],PARAMETER["central_meridian",0],PARAMETER["scale_factor",1],PARAMETER["false_easting",0],PARAMETER["false_northing",0],UNIT["metre",1,AUTHORITY["EPSG","9001"]],AXIS["Easting",EAST],AXIS["Northing",NORTH],EXTENSION["PROJ4","+proj=merc +a=6378137 +b=6378137 +lat_ts=0 +lon_0=0 +x_0=0 +y_0=0 +k=1 +units=m +nadgrids=@null +wktext +no_defs"],AUTHORITY["EPSG","3857"]]"#;
    /// gpkg.register_srs(
    ///     "WGS 84 / Pseudo-Mercator",
    ///     3857,
    ///     "EPSG",
    ///     3857,
    ///     definition,
    ///     "Web Mercator / Pseudo-Mercator (EPSG:3857)",
    /// ).expect("register srs");
    /// ```
    pub fn register_srs(
        &self,
        srs_name: &str,
        srs_id: i32,
        organization: &str,
        organization_coordsys_id: i32,
        definition: &str,
        description: &str,
    ) -> Result<()> {
        if self.read_only {
            return Err(GpkgError::ReadOnly);
        }

        self.conn.execute(
            "INSERT INTO gpkg_spatial_ref_sys \
            (srs_name, srs_id, organization, organization_coordsys_id, definition, description) \
            VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            rusqlite::params![
                srs_name,
                srs_id,
                organization,
                organization_coordsys_id,
                definition,
                description
            ],
        )?;
        Ok(())
    }

    /// Register an EPSG code with its WKT2, but without WKT1.
    #[cfg(feature = "arrow")]
    pub(crate) fn register_epsg_srs(&self, code: i32, wkt2: &str) -> Result<()> {
        if self.read_only {
            return Err(GpkgError::ReadOnly);
        }

        ensure_crs_wkt_extension(&self.conn)?;
        self.conn.execute(
            SQL_INSERT_EPSG_SRS_WITH_WKT2,
            rusqlite::params![format!("EPSG:{code}"), code, wkt2],
        )?;
        Ok(())
    }

    /// List the names of the feature layers (tables with `data_type = 'features'`).
    ///
    /// This includes the layers defined as SQL views, which [`Gpkg::get_layer()`]
    /// cannot open.
    ///
    /// Example:
    /// ```no_run
    /// use rusqlite_gpkg::Gpkg;
    ///
    /// let gpkg = Gpkg::open_read_only("data/example.gpkg")?;
    /// let layers = gpkg.list_layers()?;
    /// # Ok::<(), rusqlite_gpkg::GpkgError>(())
    /// ```
    pub fn list_layers(&self) -> Result<Vec<String>> {
        let mut stmt = self.conn.prepare(SQL_LIST_LAYERS)?;
        let layers = stmt
            .query_map([], |row| row.get(0))?
            .collect::<std::result::Result<Vec<String>, _>>()?;
        Ok(layers)
    }

    /// List the names of the attribute tables (tables with `data_type = 'attributes'`).
    ///
    /// This includes the attribute tables defined as SQL views, which
    /// [`Gpkg::get_attribute_table()`] cannot open.
    ///
    /// Example:
    /// ```no_run
    /// use rusqlite_gpkg::Gpkg;
    ///
    /// let gpkg = Gpkg::open_read_only("data/example.gpkg")?;
    /// let tables = gpkg.list_attribute_tables()?;
    /// # Ok::<(), rusqlite_gpkg::GpkgError>(())
    /// ```
    pub fn list_attribute_tables(&self) -> Result<Vec<String>> {
        let mut stmt = self.conn.prepare(SQL_LIST_ATTRIBUTE_TABLES)?;
        let tables = stmt
            .query_map([], |row| row.get(0))?
            .collect::<std::result::Result<Vec<String>, _>>()?;
        Ok(tables)
    }

    /// Load a layer definition and metadata by name.
    ///
    /// The name is matched ignoring ASCII case, as SQLite does for table
    /// names. The returned layer has the name as registered in `gpkg_contents`.
    /// If there is no such layer, this returns [`GpkgError::TableNotFound`].
    ///
    /// A layer defined as an SQL view is not supported: this returns
    /// [`GpkgError::NotATable`].
    ///
    /// Example:
    /// ```no_run
    /// use rusqlite_gpkg::Gpkg;
    ///
    /// let gpkg = Gpkg::open_read_only("data/example.gpkg")?;
    /// let layer = gpkg.get_layer("points")?;
    /// # Ok::<(), rusqlite_gpkg::GpkgError>(())
    /// ```
    pub fn get_layer(&self, layer_name: &str) -> Result<GpkgLayer> {
        // A layer can be read without gpkg_contents, so a failure here is not an error.
        let registered = self.registered_table(layer_name).ok();
        let layer_name = registered.as_ref().map_or(layer_name, |(name, _)| name);

        // Guard: if this table exists but is not a feature layer, give a clear error.
        if let Some((_, data_type)) = &registered
            && data_type != "features"
        {
            if data_type == "attributes" {
                return Err(GpkgError::NotAFeatureLayer {
                    layer_name: layer_name.to_string(),
                });
            }
            return Err(GpkgError::UnsupportedDataType {
                layer_name: layer_name.to_string(),
                data_type: data_type.clone(),
            });
        }

        let (geometry_column, geometry_type, geometry_dimension, srs_id) =
            self.get_geometry_column_and_srs_id(layer_name)?;
        let (primary_key, mut other_columns) = self.get_column_specs(layer_name)?;
        let geometry_index = other_columns
            .iter()
            .position(|spec| spec.name == geometry_column)
            .ok_or_else(|| GpkgError::MissingGeometryColumn {
                layer_name: layer_name.to_string(),
            })?;
        other_columns.remove(geometry_index);

        let insert_statement = InsertStatement::new(
            GpkgLayer::build_insert_sql(layer_name, &geometry_column, &other_columns),
            self.primary_key_source(layer_name)?,
            &primary_key.name,
        );
        let update_sql = GpkgLayer::build_update_sql(
            layer_name,
            &geometry_column,
            &primary_key.name,
            &other_columns,
        );
        let property_index_by_name = property_index_by_name(&other_columns);

        Ok(GpkgLayer {
            conn: self.conn.clone(),
            is_read_only: self.read_only,
            layer_name: layer_name.to_string(),
            geometry_column,
            primary_key,
            geometry_type,
            geometry_dimension,
            srs_id,
            property_columns: other_columns,
            property_index_by_name,
            insert_statement,
            update_sql,
            contents_state: self.contents_state.clone(),
        })
    }

    /// Create a new layer.
    ///
    /// The creation runs in a single transaction; if it fails, the GeoPackage
    /// is left unchanged.
    ///
    /// Example:
    /// ```no_run
    /// use geo_types::Point;
    /// use rusqlite_gpkg::{DimensionSpec, ColumnSpec, ColumnType, Gpkg, params};
    ///
    /// let gpkg = Gpkg::open_in_memory()?;
    /// let columns = vec![ColumnSpec {
    ///     name: "name".to_string(),
    ///     column_type: ColumnType::Varchar,
    /// }];
    /// let layer = gpkg.create_layer(
    ///     "points",
    ///     "geom",
    ///     wkb::reader::GeometryType::Point,
    ///     DimensionSpec::xy(),
    ///     4326,
    ///     &columns,
    /// )?;
    /// layer.insert(Point::new(1.0, 2.0), params!["alpha"])?;
    /// # Ok::<(), rusqlite_gpkg::GpkgError>(())
    /// ```
    ///
    /// To mix geometries of different types in the layer, use
    /// [`GeometryTypeSpec::Any`] as `geometry_type`.
    pub fn create_layer(
        &self,
        layer_name: &str,
        geometry_column: &str,
        geometry_type: impl Into<GeometryTypeSpec>,
        geometry_dimension: DimensionSpec,
        srs_id: i32,
        other_column_specs: &[ColumnSpec],
    ) -> Result<GpkgLayer> {
        if self.read_only {
            return Err(GpkgError::ReadOnly);
        }

        if self.table_exists_in_contents(layer_name)? {
            return Err(GpkgError::LayerAlreadyExists {
                layer_name: layer_name.to_string(),
            });
        }

        let srs_exists: i64 = self.conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM gpkg_spatial_ref_sys WHERE srs_id = ?1)",
            rusqlite::params![srs_id],
            |row| row.get(0),
        )?;
        if srs_exists == 0 {
            return Err(GpkgError::MissingSpatialRefSysId { srs_id });
        }

        let geometry_type = geometry_type.into();
        let geometry_type_name = geometry_type_to_str(geometry_type)
            .ok_or_else(|| GpkgError::UnsupportedGeometryType(format!("{geometry_type:?}")))?;
        let (z, m) = geometry_dimension.to_zm();

        let columns = std::iter::once((geometry_column, geometry_type_name))
            .chain(column_definitions(other_column_specs)?);

        let create_sql = sql_create_table(layer_name, columns);

        // Rolled back on drop unless committed, so a failure in any step
        // leaves the GeoPackage unchanged.
        let tx = Transaction::begin(&self.conn)?;

        tx.execute_batch(&create_sql)?;
        tx.execute(
            SQL_INSERT_GPKG_CONTENTS,
            rusqlite::params![layer_name, layer_name, srs_id],
        )?;
        tx.execute(
            SQL_INSERT_GPKG_GEOMETRY_COLUMNS,
            rusqlite::params![
                layer_name,
                geometry_column,
                geometry_type_name,
                srs_id,
                z,
                m
            ],
        )?;

        execute_rtree_sqls(&tx, layer_name, geometry_column, "fid")?;

        tx.commit()?;
        // There may have been another layer of the same name.
        self.contents_state.retry_extent(layer_name);

        let insert_statement = InsertStatement::new(
            GpkgLayer::build_insert_sql(layer_name, geometry_column, other_column_specs),
            PrimaryKeySource::RowId,
            "fid",
        );
        let update_sql =
            GpkgLayer::build_update_sql(layer_name, geometry_column, "fid", other_column_specs);
        let property_index_by_name = property_index_by_name(other_column_specs);

        Ok(GpkgLayer {
            conn: self.conn.clone(),
            is_read_only: self.read_only,
            layer_name: layer_name.to_string(),
            geometry_column: geometry_column.to_string(),
            primary_key: ColumnSpec {
                name: "fid".to_string(),
                column_type: ColumnType::Integer,
            },
            geometry_type,
            geometry_dimension,
            srs_id,
            property_columns: other_column_specs.to_vec(),
            property_index_by_name,
            insert_statement,
            update_sql,
            contents_state: self.contents_state.clone(),
        })
    }

    /// Delete a layer.
    ///
    /// This removes the feature table, its R-tree spatial index (if any; an
    /// R-tree of the same name that belongs to another layer is kept), and
    /// every row that refers to the layer in `gpkg_contents`,
    /// `gpkg_geometry_columns`, and `gpkg_extensions`. If the GeoPackage has
    /// them, the layer's rows in `gpkg_ogr_contents`, `gpkg_data_columns`,
    /// `gpkg_metadata_reference` (and the `gpkg_metadata` records that nothing
    /// else uses), and `gpkgext_relations` are removed as well.
    ///
    /// The deletion runs in a single transaction; if it fails, the GeoPackage
    /// is left unchanged.
    ///
    /// Example:
    /// ```no_run
    /// use rusqlite_gpkg::Gpkg;
    ///
    /// let gpkg = Gpkg::open("data/example.gpkg")?;
    /// gpkg.delete_layer("points")?;
    /// # Ok::<(), rusqlite_gpkg::GpkgError>(())
    /// ```
    pub fn delete_layer(&self, layer_name: &str) -> Result<()> {
        if self.read_only {
            return Err(GpkgError::ReadOnly);
        }

        // Guard: don't try to delete non-feature tables via delete_layer.
        if let Ok((_, data_type)) = self.registered_table(layer_name)
            && data_type != "features"
        {
            if data_type == "attributes" {
                return Err(GpkgError::NotAFeatureLayer {
                    layer_name: layer_name.to_string(),
                });
            }
            return Err(GpkgError::UnsupportedDataType {
                layer_name: layer_name.to_string(),
                data_type,
            });
        }

        let (geometry_column, _, _, _) = self.get_geometry_column_and_srs_id(layer_name)?;

        // Rolled back on drop unless committed, so a failure in any step
        // leaves the GeoPackage unchanged.
        let tx = Transaction::begin(&self.conn)?;

        // Another layer's R-tree can have the same name, so drop it only if
        // its triggers are on this layer's table.
        let has_own_rtree: bool = tx.query_row(
            SQL_RTREE_TRIGGER_EXISTS,
            [layer_name, &rtree_name(layer_name, &geometry_column)],
            |row| row.get(0),
        )?;
        if has_own_rtree {
            tx.execute_batch(&gpkg_rtree_drop_sql(layer_name, &geometry_column))?;
        }

        drop_table_and_metadata(&tx, layer_name)?;

        tx.commit()?;
        Ok(())
    }

    /// Run a function in a transaction, which can be nested. The changes are
    /// committed if the function returns `Ok`, and rolled back if it returns
    /// `Err` or panics.
    ///
    /// The function must not ignore a database error (see [`Transaction`]).
    //
    // This is not public, because it's `GpkgLayer::bulk_write()` or the Arrow
    // writers that users need. Only the latter use this.
    #[cfg(any(feature = "arrow", test))]
    pub(crate) fn transaction<T>(&self, f: impl FnOnce() -> Result<T>) -> Result<T> {
        // Rolled back on drop unless committed.
        let tx = self.contents_state.begin(&self.conn)?;
        let value = f()?;
        tx.commit()?;
        Ok(value)
    }

    /// Dump the GeoPackage data to `Vec<u8>`.
    ///
    /// This is intended for environments without filesystem access (for example,
    /// running in a web browser). You can serialize an in-memory GeoPackage and
    /// move the bytes over the wire or store them in browser storage.
    ///
    /// The result is a full copy of the database. While this method runs, the
    /// database is held in memory twice more (SQLite's copy and the returned
    /// `Vec`), in addition to the live database.
    ///
    /// Example:
    /// ```no_run
    /// use rusqlite_gpkg::Gpkg;
    ///
    /// let gpkg = Gpkg::open_in_memory()?;
    /// let bytes = gpkg.to_bytes()?;
    /// # Ok::<(), rusqlite_gpkg::GpkgError>(())
    /// ```
    pub fn to_bytes(&self) -> Result<Vec<u8>> {
        use rusqlite::ffi;

        // Why this calls SQLite directly instead of `Connection::serialize()`:
        //
        // Since rusqlite 0.41, `Connection::serialize()` takes `&mut self`
        // (https://github.com/rusqlite/rusqlite/issues/1874). With
        // `SQLITE_SERIALIZE_NOCOPY`, which rusqlite tries first, SQLite returns
        // a pointer to the buffer it keeps using for the database, and a later
        // write through the same connection can reallocate that buffer and
        // leave the pointer dangling. `&mut self` stops such writes while the
        // returned data is alive. `Gpkg` cannot provide `&mut Connection`,
        // because the connection is shared with layers through `Rc`.
        //
        // This call passes flags = 0 instead. SQLite then always returns a
        // fresh copy that it never accesses again ("If the bit had been clear,
        // the returned buffer will not be accessed by SQLite after the call",
        // sqlite3.h). Nothing borrowed from the connection outlives the call,
        // so the hazard #1874 is about cannot occur.
        let mut size: ffi::sqlite3_int64 = 0;

        // SAFETY:
        // - The handle is valid for the duration of the call: `&self` keeps
        //   the `Rc<Connection>`, and therefore the connection, alive.
        // - No other thread can use the connection concurrently: `Gpkg` is
        //   neither `Send` nor `Sync` because it holds an `Rc`.
        // - The call does only what `&Connection` already allows: it reads
        //   the database (through an internal `PRAGMA page_count` statement
        //   that it finalizes before returning), and, only for a database
        //   with zero pages, runs an empty `BEGIN IMMEDIATE; COMMIT;`.
        // - The schema name is a NUL-terminated C string with static lifetime.
        let ptr = unsafe {
            ffi::sqlite3_serialize(self.conn.handle(), rusqlite::MAIN_DB.as_ptr(), &mut size, 0)
        };
        let Some(ptr) = std::ptr::NonNull::new(ptr) else {
            // With flags = 0, NULL means the allocation failed, or that the
            // page count could not be read (e.g. the file is locked). SQLite
            // does not say which, so this reports SQLITE_NOMEM, the same as
            // `Connection::serialize()` does.
            return Err(
                rusqlite::Error::SqliteFailure(ffi::Error::new(ffi::SQLITE_NOMEM), None).into(),
            );
        };

        // SAFETY:
        // - With flags = 0, a non-NULL result is a `size`-byte buffer
        //   allocated by `sqlite3_malloc64()`, as `OwnedData` requires.
        //   `OwnedData` frees it exactly once on drop, after `to_vec()`.
        // - `size` fits in `usize`: the buffer of that size was just allocated
        //   in this address space.
        let data = unsafe { rusqlite::serialize::OwnedData::from_raw_nonnull(ptr, size as usize) };
        Ok(data.to_vec())
    }

    /// Load the GeoPackage data from a dump.
    ///
    /// This is intended for environments without filesystem access (for example,
    /// running in a web browser). Provide the bytes from `Gpkg::to_bytes()` to
    /// recreate an in-memory GeoPackage.
    ///
    /// Example:
    /// ```no_run
    /// use rusqlite_gpkg::Gpkg;
    ///
    /// let gpkg = Gpkg::open_in_memory()?;
    /// let bytes = gpkg.to_bytes()?;
    /// let restored = Gpkg::from_bytes(&bytes)?;
    /// # Ok::<(), rusqlite_gpkg::GpkgError>(())
    /// ```
    pub fn from_bytes<D: AsRef<[u8]>>(data: D) -> Result<Self> {
        let mut conn = rusqlite::Connection::open_in_memory()?;

        let data = data.as_ref();

        // Bytes 18 and 19 of the SQLite header are the file format write and
        // read versions; a read version of 2 means WAL mode, which GeoPackages
        // written by other tools often use. A deserialized in-memory database
        // cannot open a WAL-mode image ("unable to open database file" on
        // first use), so load it as a rollback-journal database (1) instead.
        // This drops nothing that is in the image. Bytes from `to_bytes()`
        // include every committed transaction; a WAL-mode file read directly
        // from disk lacks whatever is still only in its `-wal` file.
        const ROLLBACK_VERSIONS: [u8; 2] = [1, 1];
        if data.get(19) == Some(&2) {
            use std::io::Read;
            let reader = (&data[..18])
                .chain(&ROLLBACK_VERSIONS[..])
                .chain(&data[20..]);
            conn.deserialize_read_exact(rusqlite::MAIN_DB, reader, data.len(), false)?;
        } else {
            conn.deserialize_read_exact(rusqlite::MAIN_DB, data, data.len(), false)?;
        }

        // Go through `new_from_conn()` so that the spatial SQL functions used
        // by the R-tree triggers are registered; without them, writes fail.
        Self::new_from_conn(Rc::new(conn), false)
    }

    /// Load an attribute table definition by name.
    ///
    /// The name is matched ignoring ASCII case, as SQLite does for table
    /// names. The returned table has the name as registered in `gpkg_contents`.
    /// If there is no such table, this returns [`GpkgError::TableNotFound`].
    ///
    /// An attribute table defined as an SQL view is not supported: this returns
    /// [`GpkgError::NotATable`].
    ///
    /// Example:
    /// ```no_run
    /// use rusqlite_gpkg::Gpkg;
    ///
    /// let gpkg = Gpkg::open_read_only("data/example.gpkg")?;
    /// let table = gpkg.get_attribute_table("observations")?;
    /// # Ok::<(), rusqlite_gpkg::GpkgError>(())
    /// ```
    pub fn get_attribute_table(&self, table_name: &str) -> Result<GpkgAttributeTable> {
        let (table_name, data_type) = self.registered_table(table_name)?;
        let table_name = table_name.as_str();
        if data_type != "attributes" {
            if data_type == "features" {
                return Err(GpkgError::NotAnAttributeTable {
                    layer_name: table_name.to_string(),
                });
            }
            return Err(GpkgError::UnsupportedDataType {
                layer_name: table_name.to_string(),
                data_type,
            });
        }

        let (primary_key, other_columns) = self.get_column_specs(table_name)?;
        ensure_no_geometry_column(&other_columns)?;

        let insert_statement = InsertStatement::new(
            GpkgAttributeTable::build_insert_sql(table_name, &other_columns),
            self.primary_key_source(table_name)?,
            &primary_key.name,
        );
        let update_sql =
            GpkgAttributeTable::build_update_sql(table_name, &primary_key.name, &other_columns);
        let property_index_by_name = property_index_by_name(&other_columns);

        Ok(GpkgAttributeTable {
            conn: self.conn.clone(),
            is_read_only: self.read_only,
            table_name: table_name.to_string(),
            primary_key,
            property_columns: other_columns,
            property_index_by_name,
            insert_statement,
            update_sql,
        })
    }

    /// Create a new attribute table (non-spatial, no geometry column).
    ///
    /// The creation runs in a single transaction; if it fails, the GeoPackage
    /// is left unchanged.
    ///
    /// Example:
    /// ```no_run
    /// use rusqlite_gpkg::{ColumnSpec, ColumnType, Gpkg, params};
    ///
    /// let gpkg = Gpkg::open_in_memory()?;
    /// let columns = vec![
    ///     ColumnSpec { name: "name".to_string(), column_type: ColumnType::Varchar },
    ///     ColumnSpec { name: "value".to_string(), column_type: ColumnType::Integer },
    /// ];
    /// let table = gpkg.create_attribute_table("observations", &columns)?;
    /// table.insert(params!["alpha", 7_i64])?;
    /// # Ok::<(), rusqlite_gpkg::GpkgError>(())
    /// ```
    pub fn create_attribute_table(
        &self,
        table_name: &str,
        column_specs: &[ColumnSpec],
    ) -> Result<GpkgAttributeTable> {
        if self.read_only {
            return Err(GpkgError::ReadOnly);
        }

        if self.table_exists_in_contents(table_name)? {
            return Err(GpkgError::LayerAlreadyExists {
                layer_name: table_name.to_string(),
            });
        }

        ensure_no_geometry_column(column_specs)?;

        let create_sql = sql_create_table(table_name, column_definitions(column_specs)?);

        // Rolled back on drop unless committed, so a failure in any step
        // leaves the GeoPackage unchanged.
        let tx = Transaction::begin(&self.conn)?;

        tx.execute_batch(&create_sql)?;
        tx.execute(
            SQL_INSERT_GPKG_CONTENTS_ATTRIBUTES,
            rusqlite::params![table_name, table_name],
        )?;

        tx.commit()?;

        let insert_statement = InsertStatement::new(
            GpkgAttributeTable::build_insert_sql(table_name, column_specs),
            PrimaryKeySource::RowId,
            "fid",
        );
        let update_sql = GpkgAttributeTable::build_update_sql(table_name, "fid", column_specs);
        let property_index_by_name = property_index_by_name(column_specs);

        Ok(GpkgAttributeTable {
            conn: self.conn.clone(),
            is_read_only: self.read_only,
            table_name: table_name.to_string(),
            primary_key: ColumnSpec {
                name: "fid".to_string(),
                column_type: ColumnType::Integer,
            },
            property_columns: column_specs.to_vec(),
            property_index_by_name,
            insert_statement,
            update_sql,
        })
    }

    /// Delete an attribute table.
    ///
    /// This removes the table and everything that refers to it in the metadata
    /// tables, as [`Gpkg::delete_layer()`] does.
    ///
    /// The deletion runs in a single transaction; if it fails, the GeoPackage
    /// is left unchanged.
    ///
    /// Example:
    /// ```no_run
    /// use rusqlite_gpkg::Gpkg;
    ///
    /// let gpkg = Gpkg::open("data/example.gpkg")?;
    /// gpkg.delete_attribute_table("observations")?;
    /// # Ok::<(), rusqlite_gpkg::GpkgError>(())
    /// ```
    pub fn delete_attribute_table(&self, table_name: &str) -> Result<()> {
        if self.read_only {
            return Err(GpkgError::ReadOnly);
        }

        let (_, data_type) = self.registered_table(table_name)?;
        if data_type != "attributes" {
            if data_type == "features" {
                return Err(GpkgError::NotAnAttributeTable {
                    layer_name: table_name.to_string(),
                });
            }
            return Err(GpkgError::UnsupportedDataType {
                layer_name: table_name.to_string(),
                data_type,
            });
        }

        // Rolled back on drop unless committed, so a failure in any step
        // leaves the GeoPackage unchanged.
        let tx = Transaction::begin(&self.conn)?;

        drop_table_and_metadata(&tx, table_name)?;

        tx.commit()?;
        Ok(())
    }

    /// List the names of the tile pyramids (tables with `data_type = 'tiles'`).
    ///
    /// Example:
    /// ```no_run
    /// use rusqlite_gpkg::Gpkg;
    ///
    /// let gpkg = Gpkg::open_read_only("data/example.gpkg")?;
    /// let pyramids = gpkg.list_tile_pyramids()?;
    /// # Ok::<(), rusqlite_gpkg::GpkgError>(())
    /// ```
    pub fn list_tile_pyramids(&self) -> Result<Vec<String>> {
        let mut stmt = self.conn.prepare(SQL_LIST_TILE_PYRAMIDS)?;
        let tables = stmt
            .query_map([], |row| row.get(0))?
            .collect::<std::result::Result<Vec<String>, _>>()?;
        Ok(tables)
    }

    /// Load a tile pyramid and its tile matrix set by name.
    ///
    /// The name is matched ignoring ASCII case, as SQLite does for table
    /// names. The returned tile pyramid has the name as registered in `gpkg_contents`.
    /// If there is no such tile pyramid, this returns [`GpkgError::TableNotFound`].
    ///
    /// Example:
    /// ```no_run
    /// use rusqlite_gpkg::Gpkg;
    ///
    /// let gpkg = Gpkg::open_read_only("data/example.gpkg")?;
    /// let pyramid = gpkg.get_tile_pyramid("imagery")?;
    /// for matrix in &pyramid.tile_matrix_set().matrices {
    ///     let _tiles = pyramid.tile_indices(matrix.zoom_level)?;
    /// }
    /// # Ok::<(), rusqlite_gpkg::GpkgError>(())
    /// ```
    pub fn get_tile_pyramid(&self, table_name: &str) -> Result<GpkgTilePyramid> {
        let table_name = self.ensure_tile_pyramid(table_name)?;
        let table_name = table_name.as_str();

        let mut tile_matrix_set = self
            .conn
            .query_one(SQL_SELECT_GPKG_TILE_MATRIX_SET, [table_name], |row| {
                Ok(TileMatrixSet {
                    srs_id: row.get(0)?,
                    min_x: row.get(1)?,
                    min_y: row.get(2)?,
                    max_x: row.get(3)?,
                    max_y: row.get(4)?,
                    matrices: Vec::new(),
                })
            })
            .optional()?
            .ok_or_else(|| GpkgError::InvalidTileMatrixSet {
                reason: format!("table '{table_name}' has no row in gpkg_tile_matrix_set"),
            })?;

        let mut stmt = self.conn.prepare(SQL_SELECT_GPKG_TILE_MATRIX)?;
        tile_matrix_set.matrices = stmt
            .query_map([table_name], |row| {
                Ok(TileMatrix {
                    zoom_level: row.get(0)?,
                    matrix_width: row.get(1)?,
                    matrix_height: row.get(2)?,
                    tile_width: row.get(3)?,
                    tile_height: row.get(4)?,
                    pixel_x_size: row.get(5)?,
                    pixel_y_size: row.get(6)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<TileMatrix>>>()?;

        Ok(GpkgTilePyramid {
            conn: self.conn.clone(),
            is_read_only: self.read_only,
            table_name: table_name.to_string(),
            tile_matrix_set,
        })
    }

    /// Create a new, empty tile pyramid.
    ///
    /// The tile matrix set must satisfy the constraints of the GeoPackage spec
    /// (see [`TileMatrixSet`]); otherwise this returns
    /// [`GpkgError::InvalidTileMatrixSet`] without changing the GeoPackage.
    /// If the pixel sizes of adjacent zoom levels differ by a factor other
    /// than 2, the `gpkg_zoom_other` extension is declared on the table.
    ///
    /// The `srs_id` must exist in `gpkg_spatial_ref_sys` (see
    /// [`Gpkg::register_srs`]). Otherwise this returns
    /// [`GpkgError::MissingSpatialRefSysId`].
    ///
    /// The extent in `gpkg_contents` is set to the bounding box of the tile
    /// matrix set. Use [`GpkgTilePyramid::set_extent`] to narrow it.
    ///
    /// Example: a 512 x 512 pixel image in EPSG:4326, split into four tiles.
    /// See [`TileMatrixSet::for_raster`] for the zoom levels it declares.
    /// ```no_run
    /// use rusqlite_gpkg::{Gpkg, TileMatrixSet};
    ///
    /// let gpkg = Gpkg::open_in_memory()?;
    /// let extent = [139.0, 35.0, 140.0, 36.0];
    /// let tile_matrix_set = TileMatrixSet::for_raster(4326, extent, (512, 512), 256)?;
    /// let pyramid = gpkg.create_tile_pyramid("imagery", &tile_matrix_set)?;
    /// // Record the image's own extent: the bounding box can be larger.
    /// pyramid.set_extent(extent)?;
    ///
    /// let png: Vec<u8> = std::fs::read("tile_0_0.png").expect("a 256 x 256 PNG image");
    /// pyramid.put_tile(1, 0, 0, &png)?;
    /// # Ok::<(), rusqlite_gpkg::GpkgError>(())
    /// ```
    pub fn create_tile_pyramid(
        &self,
        table_name: &str,
        tile_matrix_set: &TileMatrixSet,
    ) -> Result<GpkgTilePyramid> {
        if self.read_only {
            return Err(GpkgError::ReadOnly);
        }

        if self.table_exists_in_contents(table_name)? {
            return Err(GpkgError::LayerAlreadyExists {
                layer_name: table_name.to_string(),
            });
        }

        let srs_id = tile_matrix_set.srs_id;
        let srs_exists: i64 = self.conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM gpkg_spatial_ref_sys WHERE srs_id = ?1)",
            rusqlite::params![srs_id],
            |row| row.get(0),
        )?;
        if srs_exists == 0 {
            return Err(GpkgError::MissingSpatialRefSysId { srs_id });
        }

        let &TileMatrixSet {
            min_x,
            min_y,
            max_x,
            max_y,
            ..
        } = tile_matrix_set;
        let tile_matrix_set = TileMatrixSet {
            srs_id,
            min_x,
            min_y,
            max_x,
            max_y,
            matrices: validate_tile_matrix_set(tile_matrix_set)?,
        };

        // All or nothing: a failure in the middle must not leave a table
        // without its metadata, or the other way around.
        let tx = Transaction::begin(&self.conn)?;

        ensure_tile_metadata_tables(&tx)?;
        tx.execute_batch(&sql_create_tile_pyramid_table(table_name))?;
        tx.execute(
            SQL_INSERT_GPKG_CONTENTS_TILES,
            rusqlite::params![table_name, table_name, min_x, min_y, max_x, max_y, srs_id],
        )?;
        tx.execute(
            SQL_INSERT_GPKG_TILE_MATRIX_SET,
            rusqlite::params![table_name, srs_id, min_x, min_y, max_x, max_y],
        )?;
        for m in &tile_matrix_set.matrices {
            tx.execute(
                SQL_INSERT_GPKG_TILE_MATRIX,
                rusqlite::params![
                    table_name,
                    m.zoom_level,
                    m.matrix_width,
                    m.matrix_height,
                    m.tile_width,
                    m.tile_height,
                    m.pixel_x_size,
                    m.pixel_y_size
                ],
            )?;
        }
        tx.execute_batch(&sql_create_tile_pyramid_triggers(table_name))?;
        if has_other_zoom_intervals(&tile_matrix_set.matrices) {
            let (extension_name, definition) = EXTENSION_ZOOM_OTHER;
            register_extension(&tx, table_name, "tile_data", extension_name, definition)?;
        }

        tx.commit()?;

        Ok(GpkgTilePyramid {
            conn: self.conn.clone(),
            is_read_only: self.read_only,
            table_name: table_name.to_string(),
            tile_matrix_set,
        })
    }

    /// Delete a tile pyramid.
    ///
    /// This removes the table, its tile matrix set, and everything that refers
    /// to it in the metadata tables, as [`Gpkg::delete_layer()`] does.
    ///
    /// The deletion runs in a single transaction; if it fails, the GeoPackage
    /// is left unchanged.
    ///
    /// A tile pyramid defined as an SQL view is not deleted: this returns
    /// [`GpkgError::NotATable`] without changing the GeoPackage.
    ///
    /// Example:
    /// ```no_run
    /// use rusqlite_gpkg::Gpkg;
    ///
    /// let gpkg = Gpkg::open("data/example.gpkg")?;
    /// gpkg.delete_tile_pyramid("imagery")?;
    /// # Ok::<(), rusqlite_gpkg::GpkgError>(())
    /// ```
    pub fn delete_tile_pyramid(&self, table_name: &str) -> Result<()> {
        if self.read_only {
            return Err(GpkgError::ReadOnly);
        }

        self.ensure_tile_pyramid(table_name)?;
        self.ensure_not_view(table_name)?;

        let tx = Transaction::begin(&self.conn)?;

        drop_table_and_metadata(&tx, table_name)?;

        tx.commit()?;
        Ok(())
    }

    /// Check that a table is registered in `gpkg_contents` as a tile pyramid,
    /// and return the name as registered.
    fn ensure_tile_pyramid(&self, table_name: &str) -> Result<String> {
        let (registered_name, data_type) = self.registered_table(table_name)?;
        match data_type.as_str() {
            "tiles" => Ok(registered_name),
            "features" | "attributes" => Err(GpkgError::NotATilePyramid {
                table_name: table_name.to_string(),
            }),
            _ => Err(GpkgError::UnsupportedDataType {
                layer_name: table_name.to_string(),
                data_type,
            }),
        }
    }

    /// Check that a table is not an SQL view.
    fn ensure_not_view(&self, table_name: &str) -> Result<()> {
        if is_view(&self.conn, table_name)? {
            return Err(GpkgError::NotATable {
                table_name: table_name.to_string(),
            });
        }
        Ok(())
    }

    /// Check whether a table name already exists in `gpkg_contents` (any data_type).
    fn table_exists_in_contents(&self, table_name: &str) -> Result<bool> {
        let exists: i64 = self.conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM gpkg_contents WHERE table_name = ?1 COLLATE NOCASE)",
            rusqlite::params![table_name],
            |row| row.get(0),
        )?;
        Ok(exists == 1)
    }

    /// Look up a table in `gpkg_contents`. Returns the name as registered, which
    /// can differ from the given one in case, and the `data_type`.
    fn registered_table(&self, table_name: &str) -> Result<(String, String)> {
        self.conn
            .query_row(SQL_SELECT_REGISTERED_TABLE, [table_name], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })
            .optional()?
            .ok_or_else(|| GpkgError::TableNotFound {
                table_name: table_name.to_string(),
            })
    }

    /// Look up where the primary key of an inserted row comes from.
    fn primary_key_source(&self, table_name: &str) -> Result<PrimaryKeySource> {
        let (is_rowid, has_default) = self
            .conn
            .prepare_cached(SQL_PRIMARY_KEY_SOURCE)?
            .query_row([table_name], |row| Ok((row.get(0)?, row.get(1)?)))?;
        Ok(match (is_rowid, has_default) {
            (true, _) => PrimaryKeySource::RowId,
            (false, true) => PrimaryKeySource::Default,
            (false, false) => PrimaryKeySource::Unassigned,
        })
    }

    /// Resolve the columns of a table and map their declared types. Returns the primary key, and the
    /// other columns.
    fn get_column_specs(&self, table_name: &str) -> Result<(ColumnSpec, Vec<ColumnSpec>)> {
        // SQLite reports no primary key for a view, so without this check, a valid view would look
        // like a table that lacks one.
        self.ensure_not_view(table_name)?;

        let columns = self
            .conn
            .prepare_cached(SQL_TABLE_COLUMNS)?
            .query_map([table_name], |row| {
                let declared_type: String = row.get(1)?;
                let spec = ColumnSpec {
                    name: row.get(0)?,
                    column_type: column_type_from_str(&declared_type),
                };
                // The position in the primary key, or 0 if the column is not a part of it.
                let is_primary_key = row.get::<_, i32>(2)? != 0;
                Ok((spec, is_primary_key))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        // `pragma_table_info` returns no rows for a table that does not exist (and a table has at
        // least one column), so an empty result means the table is missing. Without this check, a
        // layer that is registered in the metadata but has no table would look like a table without
        // a primary key.
        if columns.is_empty() {
            return Err(GpkgError::MissingTable {
                table_name: table_name.to_string(),
            });
        }

        let mut primary_key = None;
        let mut other_columns = Vec::new();
        for (spec, is_primary_key) in columns {
            if !is_primary_key {
                other_columns.push(spec);
            } else if primary_key.replace(spec).is_some() {
                return Err(GpkgError::CompositePrimaryKeyUnsupported {
                    layer_name: table_name.to_string(),
                });
            }
        }

        let primary_key = primary_key.ok_or_else(|| GpkgError::MissingPrimaryKeyColumn {
            layer_name: table_name.to_string(),
        })?;
        Ok((primary_key, other_columns))
    }

    /// Resolve the geometry column metadata and SRS information for a layer.
    pub(crate) fn get_geometry_column_and_srs_id(
        &self,
        layer_name: &str,
    ) -> Result<(String, GeometryTypeSpec, DimensionSpec, i32)> {
        let mut stmt = self.conn.prepare(SQL_SELECT_GEOMETRY_COLUMN_META)?;

        let geometry_column_meta = stmt
            .query_one([layer_name], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, i8>(2)?,
                    row.get::<_, i8>(3)?,
                    row.get::<_, i32>(4)?,
                ))
            })
            .optional()?;
        let Some((geometry_column, geometry_type_str, z, m, srs_id)) = geometry_column_meta else {
            // A layer can be read without gpkg_contents, so the table may not exist.
            if table_exists(&self.conn, "gpkg_contents")?
                && self.table_exists_in_contents(layer_name)?
            {
                return Err(GpkgError::MissingGeometryColumn {
                    layer_name: layer_name.to_string(),
                });
            }
            return Err(GpkgError::TableNotFound {
                table_name: layer_name.to_string(),
            });
        };

        let geometry_type = geometry_type_from_str(&geometry_type_str);
        let geometry_dimension = DimensionSpec::from_zm(z, m)?;

        Ok((geometry_column, geometry_type, geometry_dimension, srs_id))
    }
}

/// Drop a feature, attribute, or tile table, and delete everything that refers
/// to it in the metadata tables. The R-tree of a layer is not included.
fn drop_table_and_metadata(tx: &Transaction, table_name: &str) -> Result<()> {
    if table_exists(tx, "gpkg_metadata_reference")? {
        let metadata_ids = tx
            .prepare(SQL_SELECT_GPKG_METADATA_ONLY_OF_TABLE)?
            .query_map([table_name], |row| row.get::<_, i64>(0))?
            .collect::<std::result::Result<Vec<i64>, _>>()?;
        // The references must go before the records, because of the foreign key.
        tx.execute(
            &sql_delete_rows_of_table("gpkg_metadata_reference"),
            [table_name],
        )?;
        if table_exists(tx, "gpkg_metadata")? {
            let mut delete_metadata = tx.prepare(SQL_DELETE_GPKG_METADATA)?;
            for metadata_id in metadata_ids {
                delete_metadata.execute([metadata_id])?;
            }
        }
    }

    if table_exists(tx, "gpkgext_relations")? {
        // This looks up the mapping tables in gpkgext_relations.
        if table_exists(tx, "gpkg_extensions")? {
            tx.execute(SQL_DELETE_GPKG_EXTENSIONS_OF_RELATIONS, [table_name])?;
            tx.execute(SQL_DELETE_GPKG_EXTENSIONS_OF_UNUSED_RELATED_TABLES, [])?;
        }
        tx.execute(SQL_DELETE_GPKGEXT_RELATIONS, [table_name])?;
    }

    // Which of these exist depends on the GeoPackage. gpkg_contents comes last,
    // because the others have foreign keys to it.
    for metadata_table in [
        "gpkg_data_columns",
        "gpkg_ogr_contents",
        "gpkg_extensions",
        "gpkg_geometry_columns",
        "gpkg_tile_matrix",
        "gpkg_tile_matrix_set",
        "gpkg_contents",
    ] {
        if table_exists(tx, metadata_table)? {
            tx.execute(&sql_delete_rows_of_table(metadata_table), [table_name])?;
        }
    }

    tx.execute_batch(&sql_drop_table(table_name))?;
    Ok(())
}

/// The names and the declared types of the columns of a new table.
fn column_definitions(column_specs: &[ColumnSpec]) -> Result<Vec<(&str, &'static str)>> {
    column_specs
        .iter()
        .map(|spec| {
            let declared_type = column_type_to_str(spec.column_type).ok_or_else(|| {
                GpkgError::UnsupportedColumnType {
                    column: spec.name.clone(),
                    declared_type: format!("{:?}", spec.column_type),
                }
            })?;
            Ok((spec.name.as_str(), declared_type))
        })
        .collect()
}

/// Attribute tables must not have geometry columns.
fn ensure_no_geometry_column(columns: &[ColumnSpec]) -> Result<()> {
    match columns
        .iter()
        .find(|spec| spec.column_type == ColumnType::Geometry)
    {
        Some(spec) => Err(GpkgError::GeometryColumnInAttributeTable {
            column: spec.name.clone(),
        }),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::Gpkg;
    use crate::error::GpkgError;
    use crate::gpkg::layer::tests::create_points;
    use crate::gpkg::transaction::tests::TempFile;
    use crate::ogc_sql::{initialize_gpkg, table_exists};
    use crate::params;
    use crate::types::{ColumnSpec, ColumnType, DimensionSpec, GeometryTypeSpec, TileMatrixSet};
    use geo_types::Point;
    use std::fs;
    use std::time::{SystemTime, UNIX_EPOCH};
    use wkb::reader::GeometryType;

    #[test]
    fn create_layer_requires_existing_srs() {
        let gpkg = Gpkg::open_in_memory().expect("new gpkg");
        let columns: Vec<ColumnSpec> = Vec::new();
        let err = gpkg
            .create_layer(
                "missing_srs",
                "geom",
                wkb::reader::GeometryType::Point,
                DimensionSpec::xy(),
                9999,
                &columns,
            )
            .expect_err("missing srs should fail");

        assert!(matches!(
            err,
            GpkgError::MissingSpatialRefSysId { srs_id: 9999 }
        ));
    }

    #[test]
    fn layer_with_negative_srs_id() -> crate::Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let created = gpkg.create_layer(
            "plan",
            "geom",
            GeometryType::Point,
            DimensionSpec::xy(),
            -1,
            &[],
        )?;
        assert_eq!(created.srs_id, -1);
        created.insert(Point::new(1.0, 2.0), params![])?;

        let layer = gpkg.get_layer("plan")?;
        assert_eq!(layer.srs_id, -1);
        assert_eq!(layer.features()?.len(), 1);

        // The geometry header has the same srs_id, as a little-endian int32.
        let blob: Vec<u8> = gpkg
            .conn
            .query_row("SELECT geom FROM plan", [], |row| row.get(0))?;
        assert_eq!(blob[4..8], (-1i32).to_le_bytes());
        Ok(())
    }

    #[test]
    fn missing_negative_srs_id_is_reported() -> crate::Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = gpkg.create_layer(
            "layer",
            "geom",
            GeometryType::Point,
            DimensionSpec::xy(),
            -2,
            &[],
        );
        assert!(matches!(
            layer,
            Err(GpkgError::MissingSpatialRefSysId { srs_id: -2 })
        ));

        let tile_matrix_set = TileMatrixSet::for_raster(-2, [0.0, 0.0, 1.0, 1.0], (256, 256), 256)?;
        assert!(matches!(
            gpkg.create_tile_pyramid("tiles", &tile_matrix_set),
            Err(GpkgError::MissingSpatialRefSysId { srs_id: -2 })
        ));
        Ok(())
    }

    #[test]
    fn connections_do_not_use_mutexes() -> crate::Result<()> {
        // SQLite returns no mutex for a connection that is not in serialized mode.
        let has_mutex = |gpkg: &Gpkg| {
            let mutex = unsafe { rusqlite::ffi::sqlite3_db_mutex(gpkg.conn.handle()) };
            !mutex.is_null()
        };

        let file = TempFile::new("no_mutex");
        assert!(!has_mutex(&Gpkg::open(&file.0)?));
        assert!(!has_mutex(&Gpkg::open_read_only(&file.0)?));
        assert!(!has_mutex(&Gpkg::open_in_memory()?));
        Ok(())
    }

    #[test]
    fn delete_layer_rejects_read_only() {
        let gpkg =
            Gpkg::open_read_only("src/test/test_generated.gpkg").expect("open read-only gpkg");
        let err = gpkg
            .delete_layer("points")
            .expect_err("read-only should fail");
        assert!(matches!(err, GpkgError::ReadOnly));
    }

    #[test]
    fn delete_layer_removes_layer() -> Result<(), GpkgError> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = gpkg.create_layer(
            "points",
            "geom",
            GeometryType::Point,
            DimensionSpec::xy(),
            4326,
            &[],
        )?;
        layer.insert(Point::new(1.0, 2.0), params![])?;

        gpkg.delete_layer("points")?;

        assert!(gpkg.list_layers()?.is_empty());
        Ok(())
    }

    #[test]
    fn delete_layer_allows_recreating_same_name() -> Result<(), GpkgError> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = gpkg.create_layer(
            "points",
            "geom",
            GeometryType::Point,
            DimensionSpec::xy(),
            4326,
            &[],
        )?;
        layer.insert(Point::new(1.0, 2.0), params![])?;
        gpkg.delete_layer("points")?;

        let recreated = gpkg.create_layer(
            "points",
            "geom",
            GeometryType::Point,
            DimensionSpec::xy(),
            4326,
            &[],
        )?;
        recreated.insert(Point::new(3.0, 4.0), params![])?;

        Ok(())
    }

    #[test]
    fn delete_layer_keeps_other_layers_of_gdal_made_gpkg() -> Result<(), GpkgError> {
        let mut path = std::env::temp_dir();
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("time")
            .as_nanos();
        path.push(format!("rusqlite_gpkg_delete_layer_{nanos}.gpkg"));
        fs::copy("src/test/test_generated.gpkg", &path).unwrap();

        let gpkg = Gpkg::open(&path)?;
        gpkg.delete_layer("points")?;

        assert_eq!(
            gpkg.list_layers()?,
            vec!["lines".to_string(), "polygons".to_string()]
        );
        assert_eq!(gpkg.get_layer("lines")?.features()?.len(), 3);

        drop(gpkg);
        let _ = fs::remove_file(&path);
        Ok(())
    }

    #[test]
    fn delete_layer_keeps_rtree_of_other_layer_with_same_name() -> Result<(), GpkgError> {
        // Layer "a_b" (geometry "c") and layer "a" (geometry "b_c") both map to
        // the R-tree name "rtree_a_b_c", but only "a_b" has an R-tree.
        let gpkg = Gpkg::open_in_memory()?;
        let a_b = gpkg.create_layer(
            "a_b",
            "c",
            GeometryType::Point,
            DimensionSpec::xy(),
            4326,
            &[],
        )?;

        // create_layer() always makes an R-tree, so add "a" without one by hand.
        gpkg.conn.execute_batch(
            "CREATE TABLE a (fid INTEGER PRIMARY KEY AUTOINCREMENT, b_c POINT);
             INSERT INTO gpkg_contents (table_name, data_type, identifier, srs_id)
               VALUES ('a', 'features', 'a', 4326);
             INSERT INTO gpkg_geometry_columns (table_name, column_name, geometry_type_name, srs_id, z, m)
               VALUES ('a', 'b_c', 'POINT', 4326, 0, 0);",
        )?;

        gpkg.delete_layer("a")?;

        a_b.insert(Point::new(1.0, 2.0), params![])?;
        assert_eq!(gpkg.list_layers()?, vec!["a_b".to_string()]);
        Ok(())
    }

    /// The names of everything in the schema, to check that nothing is left.
    fn schema_names(conn: &rusqlite::Connection) -> Result<Vec<String>, GpkgError> {
        select_strings(conn, "SELECT name FROM sqlite_master ORDER BY name")
    }

    fn select_strings(conn: &rusqlite::Connection, sql: &str) -> Result<Vec<String>, GpkgError> {
        let values = conn
            .prepare(sql)?
            .query_map([], |row| row.get(0))?
            .collect::<rusqlite::Result<Vec<String>>>()?;
        Ok(values)
    }

    #[test]
    fn create_layer_is_rolled_back_on_error() -> Result<(), GpkgError> {
        let create = |gpkg: &Gpkg, layer_name: &str, geometry_column: &str| {
            gpkg.create_layer(
                layer_name,
                geometry_column,
                GeometryType::Point,
                DimensionSpec::xy(),
                4326,
                &[],
            )
        };

        // Both layers map to the R-tree name "rtree_a_b_c", so the last step
        // of creating the second one fails.
        let gpkg = Gpkg::open_in_memory()?;
        let a = create(&gpkg, "a", "b_c")?;
        let before = schema_names(&gpkg.conn)?;

        for _ in 0..2 {
            // The retry must fail for the same reason, not because the layer
            // already exists.
            let err = create(&gpkg, "a_b", "c").expect_err("R-tree name conflicts");
            assert!(matches!(err, GpkgError::Sql(_)), "{err:?}");
            assert!(gpkg.conn.is_autocommit());
            assert_eq!(schema_names(&gpkg.conn)?, before);
            assert_eq!(gpkg.list_layers()?, vec!["a".to_string()]);
        }

        // The name is still usable, and the existing layer still works.
        create(&gpkg, "a_b", "geom")?.insert(Point::new(1.0, 2.0), params![])?;
        a.insert(Point::new(1.0, 2.0), params![])?;
        Ok(())
    }

    #[test]
    fn create_attribute_table_is_rolled_back_on_error() -> Result<(), GpkgError> {
        let gpkg = Gpkg::open_in_memory()?;
        gpkg.create_attribute_table("other", &[])?;
        // `identifier` is unique, so registering "attrs" fails.
        gpkg.conn.execute_batch(
            "UPDATE gpkg_contents SET identifier = 'attrs' WHERE table_name = 'other'",
        )?;
        let before = schema_names(&gpkg.conn)?;

        let err = gpkg
            .create_attribute_table("attrs", &[])
            .expect_err("identifier conflicts");

        assert!(matches!(err, GpkgError::Sql(_)), "{err:?}");
        assert!(gpkg.conn.is_autocommit());
        assert_eq!(schema_names(&gpkg.conn)?, before);
        assert_eq!(gpkg.list_attribute_tables()?, vec!["other".to_string()]);
        Ok(())
    }

    #[test]
    fn delete_attribute_table_is_rolled_back_on_error() -> Result<(), GpkgError> {
        let gpkg = Gpkg::open_in_memory()?;
        let columns = [ColumnSpec {
            name: "value".to_string(),
            column_type: ColumnType::Integer,
        }];
        let table = gpkg.create_attribute_table("attrs", &columns)?;
        table.insert(params![1_i64])?;
        // Foreign keys are enforced, so the row in gpkg_contents can't be
        // deleted while another table refers to it.
        gpkg.conn.execute_batch(
            "CREATE TABLE refers (table_name TEXT REFERENCES gpkg_contents(table_name));
             INSERT INTO refers VALUES ('attrs');",
        )?;

        let err = gpkg
            .delete_attribute_table("attrs")
            .expect_err("the table is referred to");

        assert!(matches!(err, GpkgError::Sql(_)), "{err:?}");
        assert!(gpkg.conn.is_autocommit());
        assert_eq!(gpkg.get_attribute_table("attrs")?.rows()?.len(), 1);

        gpkg.conn.execute_batch("DELETE FROM refers")?;
        gpkg.delete_attribute_table("attrs")?;
        assert!(gpkg.list_attribute_tables()?.is_empty());
        Ok(())
    }

    #[test]
    fn open_initializes_new_and_empty_files() -> Result<(), GpkgError> {
        let new = TempFile::new("open_new");

        let zero_bytes = TempFile::new("open_zero_bytes");
        fs::write(&zero_bytes.0, b"").expect("create an empty file");

        // Not of zero bytes, but has no tables.
        let no_tables = TempFile::new("open_no_tables");
        rusqlite::Connection::open(&no_tables.0)?
            .execute_batch("CREATE TABLE t (a); DROP TABLE t;")?;
        assert_ne!(fs::metadata(&no_tables.0).expect("metadata").len(), 0);

        for file in [new, zero_bytes, no_tables] {
            let gpkg = Gpkg::open(&file.0)?;
            create_points(&gpkg, "points")?;
            let application_id: i64 =
                gpkg.conn
                    .pragma_query_value(None, "application_id", |row| row.get(0))?;
            assert_eq!(application_id, 0x47504B47);
            drop(gpkg);

            // Opening it again keeps the content.
            assert_eq!(Gpkg::open(&file.0)?.list_layers()?, vec!["points"]);
        }
        Ok(())
    }

    #[test]
    fn open_accepts_gpkg_without_application_id() -> Result<(), GpkgError> {
        let file = TempFile::new("open_no_application_id");
        create_points(&Gpkg::open(&file.0)?, "points")?;
        rusqlite::Connection::open(&file.0)?
            .execute_batch("PRAGMA application_id = 0; PRAGMA user_version = 0;")?;

        assert_eq!(Gpkg::open(&file.0)?.list_layers()?, vec!["points"]);
        Ok(())
    }

    #[test]
    fn open_rejects_other_databases() -> Result<(), GpkgError> {
        let file = TempFile::new("open_other_database");
        rusqlite::Connection::open(&file.0)?.execute_batch("CREATE TABLE t (a)")?;
        let before = fs::read(&file.0).expect("read the file");

        let err = Gpkg::open(&file.0).expect_err("not a GeoPackage");

        assert!(matches!(err, GpkgError::NotAGeoPackage), "{err:?}");
        assert_eq!(fs::read(&file.0).expect("read the file"), before);
        Ok(())
    }

    #[test]
    fn initialize_gpkg_does_nothing_if_already_initialized() -> Result<(), GpkgError> {
        // This happens when two connections open the same new file at once.
        let gpkg = Gpkg::open_in_memory()?;
        create_points(&gpkg, "points")?;

        initialize_gpkg(&gpkg.conn)?;

        assert!(gpkg.conn.is_autocommit());
        assert_eq!(gpkg.list_layers()?, vec!["points"]);
        Ok(())
    }

    #[test]
    fn initialize_gpkg_rejects_other_databases() -> Result<(), GpkgError> {
        // This happens when another program creates its tables in an empty file
        // while open() waits for the write lock.
        let conn = rusqlite::Connection::open_in_memory()?;
        conn.execute_batch("CREATE TABLE t (a)")?;

        let err = initialize_gpkg(&conn).expect_err("not a GeoPackage");

        assert!(matches!(err, GpkgError::NotAGeoPackage), "{err:?}");
        assert!(conn.is_autocommit());
        assert_eq!(schema_names(&conn)?, vec!["t".to_string()]);
        Ok(())
    }

    #[test]
    fn initialize_gpkg_is_rolled_back_on_error() -> Result<(), GpkgError> {
        let conn = rusqlite::Connection::open_in_memory()?;
        // initialize_gpkg() creates the table of this name in the main database,
        // but then inserts into this one, because temporary tables come first.
        conn.execute_batch("CREATE TEMP TABLE gpkg_spatial_ref_sys (a)")?;

        let err = initialize_gpkg(&conn).expect_err("the insertion fails");

        assert!(matches!(err, GpkgError::Sql(_)), "{err:?}");
        assert!(conn.is_autocommit());
        assert!(schema_names(&conn)?.is_empty());
        for pragma in ["application_id", "user_version"] {
            let value: i64 = conn.pragma_query_value(None, pragma, |row| row.get(0))?;
            assert_eq!(value, 0, "{pragma}");
        }
        Ok(())
    }

    #[test]
    fn dump_roundtrips_in_memory_gpkg() -> Result<(), GpkgError> {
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

        let name_a = "alpha".to_string();
        let value_a = 7_i64;
        layer.insert(Point::new(1.0, 2.0), params![name_a, value_a])?;
        let name_b = "beta".to_string();
        let value_b = 9_i64;
        layer.insert(Point::new(-3.0, 4.5), params![name_b, value_b])?;

        let dump = gpkg.to_bytes()?;
        let mut path = std::env::temp_dir();
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("time")
            .as_nanos();
        path.push(format!("rusqlite_gpkg_dump_{nanos}.gpkg"));
        fs::write(&path, dump).unwrap();

        let reopened = Gpkg::open_read_only(&path)?;
        let layers = reopened.list_layers()?;
        assert_eq!(layers, vec!["points".to_string()]);

        let reopened_layer = reopened.get_layer("points")?;
        let features = reopened_layer.features()?;
        assert_eq!(features.len(), 2);

        assert_eq!(features[0].id(), 1);
        let name: String = features[0]
            .property("name")
            .ok_or_else(|| GpkgError::MissingProperty {
                property: "name".to_string(),
            })?
            .try_into()?;
        assert_eq!(name, "alpha");
        let value: i64 = features[0]
            .property("value")
            .ok_or_else(|| GpkgError::MissingProperty {
                property: "value".to_string(),
            })?
            .try_into()?;
        assert_eq!(value, 7);
        assert_eq!(features[0].geometry()?.geometry_type(), GeometryType::Point);

        assert_eq!(features[1].id(), 2);
        let name: String = features[1]
            .property("name")
            .ok_or_else(|| GpkgError::MissingProperty {
                property: "name".to_string(),
            })?
            .try_into()?;
        assert_eq!(name, "beta");
        let value: i64 = features[1]
            .property("value")
            .ok_or_else(|| GpkgError::MissingProperty {
                property: "value".to_string(),
            })?
            .try_into()?;
        assert_eq!(value, 9);
        assert_eq!(features[1].geometry()?.geometry_type(), GeometryType::Point);

        let _ = fs::remove_file(&path);
        Ok(())
    }

    #[test]
    fn dump_roundtrips_in_memory_gpkg_from_bytes() -> Result<(), GpkgError> {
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

        let name_a = "alpha".to_string();
        let value_a = 7_i64;
        layer.insert(Point::new(1.0, 2.0), params![name_a, value_a])?;
        let name_b = "beta".to_string();
        let value_b = 9_i64;
        layer.insert(Point::new(-3.0, 4.5), params![name_b, value_b])?;

        let dump = gpkg.to_bytes()?;

        let restored = Gpkg::from_bytes(&dump)?;

        let layers = restored.list_layers()?;
        assert_eq!(layers, vec!["points".to_string()]);

        let restored_layer = restored.get_layer("points")?;
        let features = restored_layer.features()?;
        assert_eq!(features.len(), 2);

        assert_eq!(features[0].id(), 1);
        let name: String = features[0]
            .property("name")
            .ok_or_else(|| GpkgError::MissingProperty {
                property: "name".to_string(),
            })?
            .try_into()?;
        assert_eq!(name, "alpha");
        let value: i64 = features[0]
            .property("value")
            .ok_or_else(|| GpkgError::MissingProperty {
                property: "value".to_string(),
            })?
            .try_into()?;
        assert_eq!(value, 7);
        assert_eq!(features[0].geometry()?.geometry_type(), GeometryType::Point);

        assert_eq!(features[1].id(), 2);
        let name: String = features[1]
            .property("name")
            .ok_or_else(|| GpkgError::MissingProperty {
                property: "name".to_string(),
            })?
            .try_into()?;
        assert_eq!(name, "beta");
        let value: i64 = features[1]
            .property("value")
            .ok_or_else(|| GpkgError::MissingProperty {
                property: "value".to_string(),
            })?
            .try_into()?;
        assert_eq!(value, 9);
        assert_eq!(features[1].geometry()?.geometry_type(), GeometryType::Point);

        Ok(())
    }

    #[test]
    fn create_tile_pyramid_accepts_the_result_of_for_raster() -> Result<(), GpkgError> {
        let tile_matrix_set =
            TileMatrixSet::for_raster(4326, [139.0, 35.21875, 140.171875, 36.0], (600, 400), 256)?;
        let gpkg = Gpkg::open_in_memory()?;
        gpkg.create_tile_pyramid("imagery", &tile_matrix_set)?;
        Ok(())
    }

    /// Register a layer `pts` and an attribute table `attrs` in the metadata only, without
    /// creating their tables.
    fn register_without_tables(gpkg: &Gpkg) -> Result<(), GpkgError> {
        gpkg.conn.execute_batch(
            "INSERT INTO gpkg_contents (table_name, data_type, identifier, srs_id)
             VALUES ('pts', 'features', 'pts', 4326), ('attrs', 'attributes', 'attrs', NULL);
             INSERT INTO gpkg_geometry_columns VALUES ('pts', 'geom', 'POINT', 4326, 0, 0);",
        )?;
        Ok(())
    }

    #[test]
    fn registered_but_missing_table_is_reported_as_missing() -> Result<(), GpkgError> {
        let gpkg = Gpkg::open_in_memory()?;
        register_without_tables(&gpkg)?;

        let err = gpkg.get_layer("pts").expect_err("table does not exist");
        assert!(
            matches!(&err, GpkgError::MissingTable { table_name } if table_name == "pts"),
            "{err:?}"
        );
        let err = gpkg
            .get_attribute_table("attrs")
            .expect_err("table does not exist");
        assert!(
            matches!(&err, GpkgError::MissingTable { table_name } if table_name == "attrs"),
            "{err:?}"
        );
        Ok(())
    }

    #[test]
    fn unknown_name_is_reported_as_not_found() -> Result<(), GpkgError> {
        let gpkg = Gpkg::open_in_memory()?;
        // A table that is not registered in the metadata is not found, either.
        gpkg.conn
            .execute_batch("CREATE TABLE unknown (id INTEGER PRIMARY KEY, geom POINT);")?;

        for (method, err) in [
            ("get_layer", gpkg.get_layer("unknown").err()),
            (
                "get_attribute_table",
                gpkg.get_attribute_table("unknown").err(),
            ),
            ("get_tile_pyramid", gpkg.get_tile_pyramid("unknown").err()),
            ("delete_layer", gpkg.delete_layer("unknown").err()),
            (
                "delete_attribute_table",
                gpkg.delete_attribute_table("unknown").err(),
            ),
            (
                "delete_tile_pyramid",
                gpkg.delete_tile_pyramid("unknown").err(),
            ),
        ] {
            assert!(
                matches!(&err, Some(GpkgError::TableNotFound { table_name }) if table_name == "unknown"),
                "{method}: {err:?}"
            );
        }
        assert!(table_exists(&gpkg.conn, "unknown")?);
        Ok(())
    }

    #[test]
    fn unknown_layer_is_reported_as_not_found_without_gpkg_contents() -> Result<(), GpkgError> {
        let gpkg = Gpkg::open_in_memory()?;
        gpkg.conn
            .execute_batch("PRAGMA foreign_keys = OFF; DROP TABLE gpkg_contents;")?;

        let err = gpkg.get_layer("unknown").expect_err("no such layer");
        assert!(
            matches!(&err, GpkgError::TableNotFound { table_name } if table_name == "unknown"),
            "{err:?}"
        );
        // This is not about the name, so it's still an SQL error.
        let err = gpkg
            .get_attribute_table("unknown")
            .expect_err("no gpkg_contents");
        assert!(matches!(&err, GpkgError::Sql(_)), "{err:?}");
        Ok(())
    }

    #[test]
    fn layer_without_geometry_columns_row_is_not_reported_as_not_found() -> Result<(), GpkgError> {
        let gpkg = Gpkg::open_in_memory()?;
        register_without_tables(&gpkg)?;
        gpkg.conn.execute("DELETE FROM gpkg_geometry_columns", [])?;

        for err in [gpkg.get_layer("pts").err(), gpkg.delete_layer("pts").err()] {
            assert!(
                matches!(&err, Some(GpkgError::MissingGeometryColumn { layer_name }) if layer_name == "pts"),
                "{err:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn table_without_primary_key_is_not_reported_as_missing() -> Result<(), GpkgError> {
        let gpkg = Gpkg::open_in_memory()?;
        register_without_tables(&gpkg)?;
        gpkg.conn.execute_batch(
            "CREATE TABLE pts (geom POINT, name TEXT);
             CREATE TABLE attrs (name TEXT);",
        )?;

        let err = gpkg.get_layer("pts").expect_err("no primary key");
        assert!(
            matches!(&err, GpkgError::MissingPrimaryKeyColumn { layer_name } if layer_name == "pts"),
            "{err:?}"
        );
        let err = gpkg
            .get_attribute_table("attrs")
            .expect_err("no primary key");
        assert!(
            matches!(&err, GpkgError::MissingPrimaryKeyColumn { layer_name } if layer_name == "attrs"),
            "{err:?}"
        );
        Ok(())
    }

    #[test]
    fn views_are_listed_but_cannot_be_opened() -> Result<(), GpkgError> {
        let gpkg = Gpkg::open_in_memory()?;
        register_without_tables(&gpkg)?;
        gpkg.conn.execute_batch(
            "CREATE TABLE pts_data (id INTEGER PRIMARY KEY, geom POINT, name TEXT);
             CREATE VIEW pts AS SELECT * FROM pts_data;
             CREATE TABLE attrs_data (id INTEGER PRIMARY KEY, name TEXT);
             CREATE VIEW attrs AS SELECT * FROM attrs_data;",
        )?;

        assert_eq!(gpkg.list_layers()?, ["pts"]);
        assert_eq!(gpkg.list_attribute_tables()?, ["attrs"]);

        for name in ["pts", "PTS"] {
            let err = gpkg.get_layer(name).expect_err("a view is not supported");
            assert!(
                matches!(&err, GpkgError::NotATable { table_name } if table_name == "pts"),
                "{err:?}"
            );
        }
        for name in ["attrs", "ATTRS"] {
            let err = gpkg
                .get_attribute_table(name)
                .expect_err("a view is not supported");
            assert!(
                matches!(&err, GpkgError::NotATable { table_name } if table_name == "attrs"),
                "{err:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn reads_columns_of_types_unknown_to_geopackage() -> Result<(), GpkgError> {
        // Mapped by the type affinity, not mapped, and without a type.
        const COLUMNS: &str = "a BIGINT, b JSON, c";
        const VALUES: &str = "1, 1.5, 'x'";

        let gpkg = Gpkg::open_in_memory()?;
        register_without_tables(&gpkg)?;
        // The type of the geometry column doesn't matter, because it is known
        // from gpkg_geometry_columns.
        gpkg.conn.execute_batch(&format!(
            "CREATE TABLE pts (fid INTEGER PRIMARY KEY, geom UNKNOWN_TYPE, {COLUMNS});
             CREATE TABLE attrs (fid BIGINT PRIMARY KEY, {COLUMNS});
             INSERT INTO pts VALUES (1, NULL, {VALUES});
             INSERT INTO attrs VALUES (1, {VALUES});"
        ))?;

        let expected_types = [ColumnType::Integer, ColumnType::Other, ColumnType::Other];
        let expected_values = params![1_i64, 1.5_f64, "x"];

        let layer = gpkg.get_layer("pts")?;
        let types: Vec<_> = layer
            .property_columns
            .iter()
            .map(|c| c.column_type)
            .collect();
        assert_eq!(types, expected_types);
        let features = layer.features()?;
        assert!(features[0].properties().iter().eq(expected_values));

        // The layer can also be written to.
        layer.insert(Point::new(1.0, 2.0), expected_values)?;
        let features = layer.features()?;
        assert_eq!(features.len(), 2);

        let table = gpkg.get_attribute_table("attrs")?;
        let types: Vec<_> = table
            .property_columns
            .iter()
            .map(|c| c.column_type)
            .collect();
        assert_eq!(types, expected_types);
        let rows = table.rows()?;
        assert!(rows[0].properties.iter().eq(expected_values));
        Ok(())
    }

    #[test]
    fn reads_layer_of_unsupported_geometry_type() -> Result<(), GpkgError> {
        let gpkg = Gpkg::open_in_memory()?;
        gpkg.create_layer(
            "surfaces",
            "geom",
            GeometryType::MultiPolygon,
            DimensionSpec::xy(),
            4326,
            &[ColumnSpec {
                name: "name".to_string(),
                column_type: ColumnType::Varchar,
            }],
        )?;
        gpkg.conn.execute(
            "UPDATE gpkg_geometry_columns SET geometry_type_name = 'MULTISURFACE'",
            [],
        )?;

        // An empty MultiSurface, but with the envelope from (0, 0) to (2, 2)
        let mut blob = b"GP\x00\x03".to_vec();
        blob.extend_from_slice(&4326i32.to_le_bytes());
        blob.extend([0.0f64, 2.0, 0.0, 2.0].iter().flat_map(|v| v.to_le_bytes()));
        blob.extend([1, 12, 0, 0, 0, 0, 0, 0, 0]);
        gpkg.conn.execute(
            "INSERT INTO surfaces (geom, name) VALUES (?1, 'curve')",
            [blob],
        )?;

        let layer = gpkg.get_layer("surfaces")?;
        assert_eq!(layer.geometry_type(), GeometryTypeSpec::Other);
        // The layer can contain geometries that are not curves.
        let ring = vec![(5.0, 5.0), (6.0, 5.0), (6.0, 6.0), (5.0, 5.0)];
        let polygon = geo_types::Polygon::new(ring.into(), vec![]);
        layer.insert(geo_types::MultiPolygon::from(polygon), params!["polygon"])?;

        let features = layer.features()?;
        let names: Vec<_> = features.iter().map(|f| f.property("name")).collect();
        assert_eq!(names, [Some("curve".into()), Some("polygon".into())]);
        let result = features[0].geometry();
        assert!(
            matches!(result, Err(GpkgError::UnsupportedGeometryType(_))),
            "{result:?}"
        );
        assert_eq!(
            features[1].geometry()?.geometry_type(),
            GeometryType::MultiPolygon
        );

        // The bounding box of the curve is known from its envelope.
        assert_eq!(layer.extent()?, Some([0.0, 0.0, 6.0, 6.0]));
        layer.rebuild_spatial_index()?;
        let found = layer.features_in_bbox([1.0, 1.0, 3.0, 3.0])?;
        assert_eq!(found.iter().map(|f| f.id()).collect::<Vec<_>>(), [1]);
        Ok(())
    }

    #[test]
    fn curve_without_envelope_does_not_break_the_layer() -> Result<(), GpkgError> {
        let gpkg = Gpkg::open_in_memory()?;
        let layer = gpkg.create_layer(
            "l",
            "geom",
            GeometryTypeSpec::Any,
            DimensionSpec::xy(),
            4326,
            &[],
        )?;
        // An empty MultiSurface, without the empty flag
        let mut curve = b"GP\x00\x01\x00\x00\x00\x00".to_vec();
        curve.extend([1, 12, 0, 0, 0, 0, 0, 0, 0]);
        let insert_curve = "INSERT INTO l (geom) VALUES (?1)";
        gpkg.conn.execute(insert_curve, [&curve])?;

        let ids_in = |bbox| -> Result<Vec<i64>, GpkgError> {
            let found = layer.features_in_bbox(bbox)?;
            Ok(found.iter().map(|f| f.id()).collect())
        };
        let everywhere = [-100.0, -100.0, 100.0, 100.0];
        assert!(ids_in(everywhere)?.is_empty());
        assert_eq!(layer.extent()?, None);

        // The curve can be replaced.
        layer.update(Point::new(1.0, 5.0), params![], 1)?;
        assert_eq!(ids_in(everywhere)?, [1]);

        gpkg.conn.execute(insert_curve, [&curve])?;
        layer.bulk_write(|| layer.insert(Point::new(9.0, 9.0), params![]))?;
        assert_eq!(ids_in(everywhere)?, [1, 3]);
        assert_eq!(layer.extent()?, Some([1.0, 5.0, 9.0, 9.0]));
        Ok(())
    }

    #[test]
    fn layer_of_other_geometry_type_cannot_be_created() -> Result<(), GpkgError> {
        let gpkg = Gpkg::open_in_memory()?;
        let result = gpkg.create_layer(
            "surfaces",
            "geom",
            GeometryTypeSpec::Other,
            DimensionSpec::xy(),
            4326,
            &[],
        );
        assert!(matches!(result, Err(GpkgError::UnsupportedGeometryType(_))));
        assert!(gpkg.list_layers()?.is_empty());
        Ok(())
    }

    #[test]
    fn insert_requires_assigned_primary_key() -> Result<(), GpkgError> {
        for (primary_key, is_assigned) in [
            ("fid INTEGER PRIMARY KEY", true),
            ("fid INTEGER NOT NULL, PRIMARY KEY (fid)", true),
            ("fid BIGINT DEFAULT 7 PRIMARY KEY", true),
            ("fid BIGINT PRIMARY KEY", false),
            ("fid INT PRIMARY KEY", false),
            ("fid INTEGER PRIMARY KEY DESC", false),
        ] {
            let gpkg = Gpkg::open_in_memory()?;
            register_without_tables(&gpkg)?;
            // The key comes last, because it can be a table constraint.
            gpkg.conn.execute_batch(&format!(
                "CREATE TABLE pts (geom POINT, {primary_key});
                 CREATE TABLE attrs (name TEXT, {primary_key});"
            ))?;
            let layer = gpkg.get_layer("pts")?;
            let table = gpkg.get_attribute_table("attrs")?;

            let results = [
                layer.insert(Point::new(1.0, 2.0), params![]),
                table.insert(params!["a"]),
            ];
            for result in results {
                if is_assigned {
                    result?;
                } else {
                    let err = result.expect_err(primary_key);
                    assert!(
                        matches!(&err, GpkgError::PrimaryKeyNotAssigned { column, .. } if column == "fid"),
                        "{err:?}"
                    );
                }
            }
            // Whether or not the row was inserted, the table is still readable.
            assert_eq!(layer.features()?.len(), usize::from(is_assigned));
            assert_eq!(table.rows()?.len(), usize::from(is_assigned));
        }
        Ok(())
    }

    #[test]
    fn non_integer_primary_key_is_reported() -> Result<(), GpkgError> {
        let gpkg = Gpkg::open_in_memory()?;
        register_without_tables(&gpkg)?;
        gpkg.conn.execute_batch(
            "CREATE TABLE pts (code VARCHAR(36) PRIMARY KEY, geom POINT);
             CREATE TABLE attrs (code VARCHAR(36) PRIMARY KEY, name TEXT);
             INSERT INTO pts VALUES ('abc', NULL);
             INSERT INTO attrs VALUES ('abc', 'a');",
        )?;

        let layer = gpkg.get_layer("pts")?;
        for err in [
            layer.features().err(),
            layer
                .features_batch(1)?
                .next()
                .and_then(|batch| batch.err()),
            layer.for_each_feature(|_| Ok(())).err(),
            gpkg.get_attribute_table("attrs")?.rows().err(),
        ] {
            assert!(
                matches!(&err, Some(GpkgError::NonIntegerPrimaryKey { column, .. }) if column == "code"),
                "{err:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn table_with_other_column_cannot_be_created() -> Result<(), GpkgError> {
        let gpkg = Gpkg::open_in_memory()?;
        let columns = [ColumnSpec {
            name: "extra".to_string(),
            column_type: ColumnType::Other,
        }];

        let err = gpkg
            .create_layer(
                "pts",
                "geom",
                GeometryType::Point,
                DimensionSpec::xy(),
                4326,
                &columns,
            )
            .expect_err("unsupported type");
        assert!(
            matches!(&err, GpkgError::UnsupportedColumnType { column, .. } if column == "extra"),
            "{err:?}"
        );
        let err = gpkg
            .create_attribute_table("attrs", &columns)
            .expect_err("unsupported type");
        assert!(
            matches!(&err, GpkgError::UnsupportedColumnType { column, .. } if column == "extra"),
            "{err:?}"
        );
        Ok(())
    }

    /// The number of rows in the metadata tables that refer to the table,
    /// however its name is spelled.
    fn count_metadata_rows(gpkg: &Gpkg, table_name: &str) -> Result<i64, GpkgError> {
        let mut total = 0;
        for metadata_table in [
            "gpkg_contents",
            "gpkg_geometry_columns",
            "gpkg_extensions",
            "gpkg_tile_matrix_set",
            "gpkg_tile_matrix",
        ] {
            total += gpkg.conn.query_row(
                &format!(
                    "SELECT COUNT(*) FROM {metadata_table} WHERE lower(table_name) = lower(?1)"
                ),
                [table_name],
                |row| row.get::<_, i64>(0),
            )?;
        }
        Ok(total)
    }

    type DeleteFn = fn(&Gpkg) -> Result<(), GpkgError>;

    /// Create "target" of each kind, along with the function that deletes it.
    fn gpkgs_with_target() -> Result<Vec<(&'static str, Gpkg, DeleteFn)>, GpkgError> {
        let layer = Gpkg::open_in_memory()?;
        create_points(&layer, "target")?;
        let attribute_table = Gpkg::open_in_memory()?;
        attribute_table.create_attribute_table("target", &[])?;
        let tile_pyramid = Gpkg::open_in_memory()?;
        tile_pyramid.create_tile_pyramid(
            "target",
            &TileMatrixSet::for_raster(4326, [139.0, 35.0, 140.0, 36.0], (512, 512), 256)?,
        )?;
        Ok(vec![
            ("layer", layer, |gpkg| gpkg.delete_layer("TARGET")),
            ("attribute table", attribute_table, |gpkg| {
                gpkg.delete_attribute_table("TARGET")
            }),
            ("tile pyramid", tile_pyramid, |gpkg| {
                gpkg.delete_tile_pyramid("TARGET")
            }),
        ])
    }

    #[test]
    fn delete_methods_remove_everything_that_refers_to_the_table() -> Result<(), GpkgError> {
        for (kind, gpkg, delete) in gpkgs_with_target()? {
            for name in ["other", "another", "target_map", "other_map"] {
                gpkg.create_attribute_table(name, &[])?;
            }
            // Metadata 1 is only of the target, 2 is shared with another table,
            // 3 is the parent of the metadata of another table, and 4 is also
            // of the GeoPackage as a whole.
            gpkg.conn.execute_batch(
                "CREATE TABLE gpkg_data_columns (
                   table_name TEXT NOT NULL REFERENCES gpkg_contents(table_name),
                   column_name TEXT NOT NULL,
                   PRIMARY KEY (table_name, column_name)
                 );
                 INSERT INTO gpkg_data_columns VALUES ('target', 'fid'), ('other', 'fid');

                 CREATE TABLE gpkg_ogr_contents (
                   table_name TEXT NOT NULL PRIMARY KEY,
                   feature_count INTEGER
                 );
                 INSERT INTO gpkg_ogr_contents VALUES ('target', 0), ('other', 0);

                 CREATE TABLE gpkg_metadata (id INTEGER PRIMARY KEY, metadata TEXT NOT NULL);
                 INSERT INTO gpkg_metadata
                   VALUES (1, 'own'), (2, 'shared'), (3, 'parent'), (4, 'whole'), (5, 'child');
                 CREATE TABLE gpkg_metadata_reference (
                   table_name TEXT,
                   md_file_id INTEGER NOT NULL REFERENCES gpkg_metadata(id),
                   md_parent_id INTEGER REFERENCES gpkg_metadata(id)
                 );
                 INSERT INTO gpkg_metadata_reference
                   VALUES ('target', 1, NULL), ('target', 2, NULL), ('target', 3, NULL),
                          ('target', 4, NULL), ('other', 2, NULL), ('other', 5, 3),
                          (NULL, 4, NULL);

                 CREATE TABLE gpkgext_relations (
                   id INTEGER PRIMARY KEY,
                   base_table_name TEXT NOT NULL,
                   related_table_name TEXT NOT NULL,
                   mapping_table_name TEXT NOT NULL
                 );
                 INSERT INTO gpkgext_relations
                   VALUES (1, 'target', 'other', 'target_map'),
                          (2, 'other', 'another', 'other_map');
                 INSERT INTO gpkg_extensions
                   VALUES ('gpkgext_relations', NULL, 'gpkg_related_tables', 'x', 'read-write'),
                          ('target_map', NULL, 'gpkg_related_tables', 'x', 'read-write'),
                          ('other_map', NULL, 'gpkg_related_tables', 'x', 'read-write'),
                          ('target', 'fid', 'gpkg_schema', 'x', 'read-write');",
            )?;

            delete(&gpkg)?;

            assert_eq!(count_metadata_rows(&gpkg, "target")?, 0, "{kind}");
            for (sql, expected) in [
                ("SELECT table_name FROM gpkg_data_columns", vec!["other"]),
                ("SELECT table_name FROM gpkg_ogr_contents", vec!["other"]),
                (
                    "SELECT metadata FROM gpkg_metadata ORDER BY id",
                    vec!["shared", "parent", "whole", "child"],
                ),
                (
                    "SELECT coalesce(table_name, 'NULL') || md_file_id
                     FROM gpkg_metadata_reference ORDER BY 1",
                    vec!["NULL4", "other2", "other5"],
                ),
                (
                    "SELECT mapping_table_name FROM gpkgext_relations",
                    vec!["other_map"],
                ),
                (
                    "SELECT table_name FROM gpkg_extensions
                     WHERE extension_name = 'gpkg_related_tables' ORDER BY 1",
                    vec!["gpkgext_relations", "other_map"],
                ),
                (
                    "SELECT name FROM sqlite_master WHERE tbl_name = 'target'",
                    vec![],
                ),
            ] {
                assert_eq!(select_strings(&gpkg.conn, sql)?, expected, "{kind}: {sql}");
            }
        }
        Ok(())
    }

    #[test]
    fn delete_methods_work_without_optional_tables() -> Result<(), GpkgError> {
        for (kind, gpkg, delete) in gpkgs_with_target()? {
            // gpkg_metadata_reference without gpkg_metadata is not valid, but
            // must not leave a reference to the deleted table.
            gpkg.conn.execute_batch(
                "DROP TABLE gpkg_extensions;
                 CREATE TABLE gpkg_metadata_reference (
                   table_name TEXT, md_file_id INTEGER NOT NULL, md_parent_id INTEGER
                 );
                 INSERT INTO gpkg_metadata_reference VALUES ('target', 1, NULL);",
            )?;

            delete(&gpkg)?;

            for table_name in ["gpkg_contents", "gpkg_metadata_reference"] {
                let sql = format!("SELECT table_name FROM {table_name}");
                assert!(
                    select_strings(&gpkg.conn, &sql)?.is_empty(),
                    "{kind}: {sql}"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn layer_name_is_case_insensitive() -> Result<(), GpkgError> {
        let gpkg = Gpkg::open_in_memory()?;
        let create = |name: &str| {
            gpkg.create_layer(
                name,
                "geom",
                GeometryType::Point,
                DimensionSpec::xy(),
                4326,
                &[],
            )
        };
        create("points")?;

        let layer = gpkg.get_layer("POINTS")?;
        assert_eq!(layer.layer_name, "points");
        layer.insert(Point::new(1.0, 2.0), params![])?;
        assert_eq!(gpkg.get_layer("points")?.features()?.len(), 1);

        let err = create("POINTS").expect_err("the table exists");
        assert!(
            matches!(&err, GpkgError::LayerAlreadyExists { layer_name } if layer_name == "POINTS"),
            "{err:?}"
        );
        // The other kinds of tables share the namespace.
        let err = gpkg
            .create_attribute_table("Points", &[])
            .expect_err("the table exists");
        assert!(
            matches!(err, GpkgError::LayerAlreadyExists { .. }),
            "{err:?}"
        );
        let err = gpkg
            .get_attribute_table("POINTS")
            .expect_err("it is a feature layer");
        assert!(
            matches!(err, GpkgError::NotAnAttributeTable { .. }),
            "{err:?}"
        );

        // Nothing about the layer is left behind, including its R-tree.
        gpkg.delete_layer("Points")?;
        assert_eq!(count_metadata_rows(&gpkg, "points")?, 0);
        create("POINTS")?;
        assert_eq!(gpkg.list_layers()?, ["POINTS"]);
        Ok(())
    }

    #[test]
    fn layer_name_can_differ_in_case_between_metadata_tables() -> Result<(), GpkgError> {
        let gpkg = Gpkg::open_in_memory()?;
        gpkg.conn.execute_batch(
            "PRAGMA foreign_keys = OFF;
             CREATE TABLE Points (fid INTEGER PRIMARY KEY, geom POINT);
             INSERT INTO gpkg_contents (table_name, data_type, identifier, srs_id)
             VALUES ('points', 'features', 'points', 4326);
             INSERT INTO gpkg_geometry_columns VALUES ('POINTS', 'geom', 'POINT', 4326, 0, 0);",
        )?;

        assert_eq!(gpkg.get_layer("points")?.layer_name, "points");
        gpkg.delete_layer("points")?;
        assert_eq!(count_metadata_rows(&gpkg, "points")?, 0);
        Ok(())
    }

    #[test]
    fn attribute_table_name_is_case_insensitive() -> Result<(), GpkgError> {
        let gpkg = Gpkg::open_in_memory()?;
        gpkg.create_attribute_table("observations", &[])?;

        let table = gpkg.get_attribute_table("Observations")?;
        assert_eq!(table.table_name, "observations");
        let err = gpkg
            .create_attribute_table("OBSERVATIONS", &[])
            .expect_err("the table exists");
        assert!(
            matches!(err, GpkgError::LayerAlreadyExists { .. }),
            "{err:?}"
        );

        gpkg.delete_attribute_table("OBSERVATIONS")?;
        assert_eq!(count_metadata_rows(&gpkg, "observations")?, 0);
        Ok(())
    }

    #[test]
    fn tile_pyramid_name_is_case_insensitive() -> Result<(), GpkgError> {
        let tile_matrix_set =
            TileMatrixSet::for_raster(4326, [139.0, 35.0, 140.0, 36.0], (512, 512), 256)?;
        let gpkg = Gpkg::open_in_memory()?;
        gpkg.create_tile_pyramid("imagery", &tile_matrix_set)?;

        let pyramid = gpkg.get_tile_pyramid("Imagery")?;
        assert_eq!(pyramid.table_name(), "imagery");
        assert_eq!(
            pyramid.tile_matrix_set().matrices.len(),
            tile_matrix_set.matrices.len()
        );
        let err = gpkg
            .create_tile_pyramid("IMAGERY", &tile_matrix_set)
            .expect_err("the table exists");
        assert!(
            matches!(err, GpkgError::LayerAlreadyExists { .. }),
            "{err:?}"
        );

        gpkg.delete_tile_pyramid("IMAGERY")?;
        assert_eq!(count_metadata_rows(&gpkg, "imagery")?, 0);
        Ok(())
    }

    #[test]
    fn view_is_not_deleted_as_tile_pyramid_by_name_in_other_case() -> Result<(), GpkgError> {
        let gpkg = Gpkg::open_in_memory()?;
        gpkg.conn.execute_batch(
            "CREATE VIEW imagery AS SELECT 1 AS id;
             INSERT INTO gpkg_contents (table_name, data_type, identifier, srs_id)
             VALUES ('imagery', 'tiles', 'imagery', 4326);",
        )?;
        let err = gpkg
            .delete_tile_pyramid("IMAGERY")
            .expect_err("a view must not be deleted");
        assert!(matches!(err, GpkgError::NotATable { .. }), "{err:?}");
        Ok(())
    }

    #[test]
    fn exact_name_is_preferred_over_rows_in_other_case() -> Result<(), GpkgError> {
        let tile_matrix_set =
            TileMatrixSet::for_raster(4326, [139.0, 35.0, 140.0, 36.0], (512, 512), 256)?;
        let gpkg = Gpkg::open_in_memory()?;
        gpkg.create_layer(
            "points",
            "geom",
            GeometryType::Point,
            DimensionSpec::xy(),
            4326,
            &[],
        )?;
        gpkg.create_attribute_table("observations", &[])?;
        gpkg.create_tile_pyramid("imagery", &tile_matrix_set)?;
        // Stale rows. The negative rowids put them before the actual ones.
        gpkg.conn.execute_batch(
            "INSERT INTO gpkg_contents (rowid, table_name, data_type, identifier, srs_id)
             VALUES (-3, 'POINTS', 'attributes', 'stale1', 4326),
                    (-2, 'OBSERVATIONS', 'features', 'stale2', 4326),
                    (-1, 'IMAGERY', 'features', 'stale3', 4326);
             INSERT INTO gpkg_geometry_columns
               (rowid, table_name, column_name, geometry_type_name, srs_id, z, m)
             VALUES (-1, 'POINTS', 'old', 'POINT', 4326, 0, 0);
             INSERT INTO gpkg_tile_matrix_set (rowid, table_name, srs_id, min_x, min_y, max_x, max_y)
             VALUES (-1, 'IMAGERY', 4326, 0, 0, 1, 1);
             INSERT INTO gpkg_tile_matrix VALUES ('IMAGERY', 0, 1, 1, 256, 256, 1, 1);",
        )?;

        let layer = gpkg.get_layer("points")?;
        assert_eq!(layer.layer_name, "points");
        assert_eq!(layer.geometry_column, "geom");
        let table = gpkg.get_attribute_table("observations")?;
        assert_eq!(table.table_name, "observations");
        let pyramid = gpkg.get_tile_pyramid("imagery")?;
        assert_eq!(pyramid.table_name(), "imagery");
        assert_eq!(pyramid.tile_matrix_set(), &tile_matrix_set);
        assert_eq!(pyramid.extent()?, Some([139.0, 35.0, 140.0, 36.0]));

        gpkg.delete_layer("points")?;
        gpkg.delete_attribute_table("observations")?;
        gpkg.delete_tile_pyramid("imagery")?;
        Ok(())
    }

    #[test]
    fn get_layer_works_without_gpkg_contents() -> Result<(), GpkgError> {
        let gpkg = Gpkg::open_in_memory()?;
        gpkg.create_layer(
            "points",
            "geom",
            GeometryType::Point,
            DimensionSpec::xy(),
            4326,
            &[],
        )?;
        gpkg.conn
            .execute_batch("PRAGMA foreign_keys = OFF; DROP TABLE gpkg_contents;")?;

        assert_eq!(gpkg.get_layer("points")?.layer_name, "points");
        Ok(())
    }
}
