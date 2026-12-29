# Changelog

<!-- next-header -->
## [Unreleased] (ReleaseDate)

### Added

- The readers can read only some of the property columns (#141). The other columns are not read from the database, which is several times faster for a layer with many columns or with long text or blob values.
  - `GpkgLayer::select_columns()` returns a `GpkgLayerReader`, which has the same methods for reading features as the layer: `features()`, `features_batch()`, `features_in_bbox()`, `for_each_feature()`, and so on.
  - `ArrowGpkgReader::new_with_columns()` and `ArrowGpkgAttributeReader::new_with_columns()` do the same for Arrow. The schema has only the primary key and the selected columns (and the geometry).
- `GpkgLayer::delete()` and `GpkgAttributeTable::delete()` delete the feature or the row with the given ID, and return whether it existed (#109).
- Spatial queries and layer statistics (#111).
  - `GpkgLayer::features_in_bbox()` returns the features whose bounding box intersects a box, `[min_x, min_y, max_x, max_y]`. It finds them through the R-tree spatial index. `for_each_feature_in_bbox()` and `try_for_each_feature_in_bbox()` visit them without collecting them.
  - `GpkgLayer::feature_count()` returns the number of features, and `GpkgLayer::extent()` the bounding box of all of them.
- `GpkgLayer::for_each_feature()` calls a function for each feature of a layer, without collecting them. The function gets a `GpkgFeatureRef`, a feature that borrows from the current row: nothing is allocated per feature, and a property is only read when it is asked for (#138).
  - `GpkgFeatureRef` gives the id, the geometry as `Wkb`, and the properties as `ValueRef`, by name (`property()`) or by position (`property_at()`, `properties()`). `to_owned()` copies it into a `GpkgFeature`.
  - `ValueRef` is the borrowed counterpart of `Value`, with the same conversions.
  - `GpkgLayer::try_for_each_feature()` does the same for a function that returns an error type of its own.
- `GpkgFeature::property_ref()` returns a property by name as `&Value`, without the clone that `property()` makes. `GpkgLayer::property_index()` returns the position of a property in `GpkgFeature::properties()`, so that a loop over many features does not hash the name for each of them (#142).
- Support tile pyramids, i.e. raster data stored as image tiles (`data_type = 'tiles'` in `gpkg_contents`, GeoPackage spec Section 2.2) (#23).
  - New types: `GpkgTilePyramid`, `GpkgTile`, `TileMatrixSet`, `TileMatrix`, `TileFormat`.
  - New `Gpkg` methods: `create_tile_pyramid()`, `get_tile_pyramid()`, `delete_tile_pyramid()`, `list_tile_pyramids()`.
  - New `GpkgError` variants: `NotATilePyramid`, `NotATable`, `InvalidTileMatrixSet`, `UnsupportedTileFormat`, `TileOutOfRange`, `TileSizeMismatch`, `InvalidExtent`, and (behind the `image` feature) `Image`.
  - Optional `image` feature for decoding and encoding tiles as `image::DynamicImage` via `GpkgTile::decode()`, `TryFrom<GpkgTile>` / `TryFrom<&GpkgTile>`, `GpkgTilePyramid::decode_tile()`, and `GpkgTilePyramid::put_image()` (#75).
  - `GpkgTilePyramid::table_name()` returns the name of the tile pyramid's table.
  - `delete_tile_pyramid()` does not delete a tile pyramid defined as an SQL view; it returns `NotATable` and leaves the GeoPackage unchanged.
  - `TileMatrixSet::for_raster()` builds the tile matrix set of a raster from its extent, its size in pixels, and the tile size, laid out the way GDAL does. `TileMatrixSet::web_mercator()` builds the tile matrix set of web map tiles (XYZ tiles, MBTiles).
  - `put_tile()` rejects an image whose size in pixels differs from the tile size of the zoom level. The size is read from the image header; the image is not decoded.
  - The `gpkg_webp` extension is declared when a WebP tile is stored, and the `gpkg_zoom_other` extension when zoom levels differ by a factor other than 2.
- `GpkgLayer::bulk_write()` runs a closure in a transaction with the maintenance of the R-tree spatial index put off, for writing many features. The index is rebuilt once at the end instead of being updated on every write. If the closure fails, everything is rolled back. If the closure ignores an error on which SQLite rolls back the transaction by itself (e.g. a full disk), `bulk_write()` returns the new `GpkgError::TransactionRolledBack`.
  - The index is built in Rust and written directly to the tables in which SQLite stores an R-tree, without going through SQLite's R\*Tree module, which can only insert one row at a time. The result is the same index content, packed into fewer nodes.
  - If the layer was empty and the closure only inserts features, the index is built from the bounding boxes collected during the insertions, without reading the geometries again.
  - `GpkgLayer::rebuild_spatial_index()` rebuilds the index of a layer in the same way. It returns the new `GpkgError::MissingSpatialIndex` if the layer has none.
- NULL geometries can now be written (#93). `GpkgLayer::insert()` and `GpkgLayer::update()` now also accept an `Option` of a geometry, and write `None` as NULL. `None` alone needs a type, e.g. `None::<Point>`. Existing calls do not need to change, unless they specify the type parameters explicitly (`insert::<Point, _>`): there is one more of them, for the new trait `MaybeGeometry`.
- More conversions of `Value` (#112):
  - `Option<String>` and `Option<&str>`, for nullable text columns, and `String` from `&Value`. `&str` and `Option<&str>` borrow, so they are converted from `&Value`.
  - `Vec<u8>` and `&[u8]` from `Value::Blob`, and `Option` of them.
  - `Value::from()` accepts `Vec<u8>` and `&[u8]`, so `params!` can take a blob.
- `ArrowGpkgWriter::write_all()` writes all the batches of a `RecordBatchReader` in one transaction, and builds the spatial index once at the end, like `GpkgLayer::bulk_write()`. This is several times faster than calling `write()` for each batch.
- `ArrowGpkgWriter` accepts more encodings of the geometry column. All of them are stored as WKB, and can be mixed between batches.
  - The native GeoArrow types: `geoarrow.point`, `geoarrow.linestring`, `geoarrow.polygon`, `geoarrow.multipoint`, `geoarrow.multilinestring`, `geoarrow.multipolygon`, `geoarrow.geometrycollection`, and `geoarrow.geometry`. If there is a `geoarrow.wkb` column, too, it is the geometry column.
  - WKB in a `BinaryView`, which DataFusion and the tools built on it use for the WKB in Parquet files.
- `ArrowGpkgWriter` and `ArrowGpkgAttributeWriter` accept `Date32` and `Timestamp` columns, and store them as `DATE` and `DATETIME` (#106). So, copying a table keeps these columns, which previously became `TEXT`. A timestamp is stored in UTC, and one without a time zone is regarded as UTC. The format of GeoPackage has milliseconds, but a timestamp with microseconds is stored with 6 digits, so that nothing is lost; cast the column to milliseconds first to avoid that. A value that GeoPackage cannot represent, i.e. a timestamp more precise than a microsecond, or a year not between 0 and 9999, is the new `GpkgError::UnsupportedArrowValue`.

### Changed

- **Breaking:** The record batches of `ArrowGpkgReader` and `ArrowGpkgAttributeReader` now contain the primary key, as the first column (#105). The other columns are therefore shifted by one; the geometry is still the last one. An integer key is an `Int64`, and a text key a string (a BLOB in it is in hexadecimal). A key of another type is converted like any other column of that type. To get the same batches as before, remove the column, e.g. with `RecordBatch::remove_column(0)`.
  - `ArrowGpkgWriter` and `ArrowGpkgAttributeWriter` store this column as the `fid` of the new table if it is an integer, so copying a layer now keeps the ids. It is recognized by the field metadata `rusqlite_gpkg:primary_key` = `true`, not by its name. Writing the same id twice into a table is an error, so remove the column to write batches whose ids overlap, e.g. those of two layers.
  - A column named `fid` that is not stored as the primary key, and a primary key that contains nulls, are reported as the new `GpkgError::InvalidPrimaryKeyColumn`. Remove or rename such a column to copy the table.
- **Breaking:** The fields of `GpkgLayer` and `GpkgAttributeTable` are now private. Read them with the methods of the same names, e.g. replace `layer.srs_id` with `layer.srs_id()`. Previously, changing a field left the handle inconsistent with the SQL it caches (#113). The changes to the fields of `GpkgLayer` below apply to these methods.
- **Breaking:** The dimension of a layer is now a `DimensionSpec` instead of `wkb::reader::Dimension`. This affects the `geometry_dimension` argument of `Gpkg::create_layer()` and the `geometry_dimension` field of `GpkgLayer` and `GpkgLayerMetadata`. Replace `Dimension::Xy` with `DimensionSpec::xy()`, and likewise for `xyz()`, `xym()`, and `xyzm()`. To get a `Dimension` from the field, use `Dimension::try_from()`, which returns an error if Z or M is optional (#77).
- **Breaking:** The geometry type of a layer is now a `GeometryTypeSpec` instead of `wkb::reader::GeometryType`. This affects the `geometry_type` field of `GpkgLayer` and `GpkgLayerMetadata`. `GeometryTypeSpec::Any` is `GEOMETRY`, and `GeometryTypeSpec::Only(geometry_type)` is a specific type. Previously, `GEOMETRY` could not be told apart from `GEOMETRYCOLLECTION`. `Gpkg::create_layer()` accepts both `GeometryTypeSpec` and `GeometryType`, so it can now create a `GEOMETRY` layer, and existing calls do not need to change their `geometry_type` argument.
- **Breaking:** The `srs_id` of a layer is now an `i32` instead of a `u32`, as in `register_srs()` and in the GeoPackage spec, where it can be negative. This affects the `srs_id` argument of `Gpkg::create_layer()` and the `srs_id` field of `GpkgLayer`, `GpkgLayerMetadata`, and `GpkgError::MissingSpatialRefSysId` (#86).
- **Breaking:** `Value` now implements `rusqlite::types::FromSql` instead of `From<rusqlite::types::ValueRef>`, because the conversion can fail (#85). Replace `Value::from(value_ref)` with `Value::column_result(value_ref)?`, or read the column with `row.get::<_, Value>(idx)?`.
- **Breaking:** `Option<T>` is now converted from an owned `Value` if `T` implements `TryFrom<Value>`, instead of `TryFrom<&Value>` (#112). This only affects types of your own that implement just the latter. Convert from `&Value` for them, or implement `TryFrom<Value>` as well.
- **Breaking:** `Value` now implements `TryFrom` instead of `From` for `u64` and `usize`, and returns `GpkgError::ValueOutOfRange` for a value above `i64::MAX`, which SQLite cannot store as an integer. Previously, such a value silently became a negative number. This also affects `params!`: replace `params![n]` with `params![Value::try_from(n)?]`, and, for an `Option`, with `params![n.map(Value::try_from).transpose()?]` (#98).
- **Breaking:** `GpkgLayer::insert()` and `GpkgLayer::update()` now check the geometry against what the layer declares (#110). They return the new `GpkgError::GeometryTypeMismatch` for a geometry of another type, and `GpkgError::GeometryDimensionMismatch` for one that has a Z or M value that the layer prohibits, or lacks one that is mandatory. Previously, such a geometry was written, and the file contradicted its own `gpkg_geometry_columns`. To mix geometries in a layer, create it with `GeometryTypeSpec::Any`, or with optional Z and M, e.g. `DimensionSpec::from_zm(2, 2)`. `ArrowGpkgWriter` is not affected.
  - The layers that `ArrowGpkgWriter` of v0.0.8 or older wrote are declared as `GEOMETRYCOLLECTION` without Z and M, whatever they contain, so `insert()` and `update()` now reject e.g. a point for them. To write to such a layer, copy it with `ArrowGpkgReader` and `ArrowGpkgWriter`, which now declares it as `GEOMETRY`. Or, change the declaration in place with SQL: `UPDATE gpkg_geometry_columns SET geometry_type_name = 'GEOMETRY', z = 2, m = 2 WHERE table_name = '<layer>'`. The geometry column of the table then still has the type `GEOMETRYCOLLECTION`, which this crate ignores, but a GeoPackage validator may report.
  - `update()` also rejects a mismatched geometry that is already in the layer, which files written by other tools can have. To change only the properties of such a feature, use SQL.
- **Breaking:** `GpkgLayer::insert()` and `GpkgAttributeTable::insert()` now return the ID of the new feature or row as `i64`, so that it can be passed to `update()` or `delete()` (#108). For a primary key declared as `INTEGER PRIMARY KEY`, as GeoPackage requires, this does not make them slower. For another key with a default value, it does, because the key has to be read back. Code that returns the result as `Result<()>` needs `?; Ok(())`.
  - If the primary key is not declared as `INTEGER PRIMARY KEY` but has a default value, and that value is not an integer (e.g. a UUID as text), `insert()` now returns `GpkgError::NonIntegerPrimaryKey` and inserts nothing. Previously, the row was inserted, but the features or rows of the table could not be read after that, except by the Arrow readers.
  - If SQLite skips the row, because of a constraint with `ON CONFLICT IGNORE` or a trigger with `RAISE(IGNORE)`, `insert()` now returns an error, because there is no ID to return. Previously, it returned `Ok(())`. Note that passing this error on with `?` in `GpkgLayer::bulk_write()` rolls back everything.
- **Breaking:** `GpkgLayer::update()` and `GpkgAttributeTable::update()` now return whether the feature or the row existed, like `delete()`. Previously, nothing told that no row had the given ID. Code that returns the result as `Result<()>` needs `?; Ok(())`.
- **Breaking:** `ColumnType` has a new variant `Other`, for a column whose declared type does not tell what the values are (see "Fixed" below). It breaks exhaustive `match`es on `ColumnType`. `Gpkg::create_layer()` and `Gpkg::create_attribute_table()` return `GpkgError::UnsupportedColumnType` for such a column, because GeoPackage has no corresponding type (#103).
- `GeometryTypeSpec` (see above) also has a variant `Other`, for a layer of a geometry type that this crate does not support, such as `MULTISURFACE`. `Gpkg::create_layer()` returns `GpkgError::UnsupportedGeometryType` for it (#103).
- **Breaking:** `GpkgError` is now `#[non_exhaustive]`, so that adding a variant is no longer a breaking change. A `match` on it needs a wildcard arm (#114).
- **Breaking:** `GpkgError::GeoArrow` now wraps `geoarrow_schema::error::GeoArrowError` instead of the message as a `String`, and returns it from `source()`. It is no longer used for errors that don't come from GeoArrow, which have new variants (#114):
  - `UnsupportedArrowType`: a column passed to an Arrow writer is of a data type that is not supported.
  - `UnsupportedGeometryEncoding`: the geometry column passed to `ArrowGpkgWriter` is in an encoding that it does not support, such as `geoarrow.wkt`.
  - `UnsupportedCrs`: the `srs_id` cannot be determined from the CRS of the geometry column.
  - A schema without a geometry column is reported as the existing `MissingGeometryColumn`, and extension metadata that cannot be parsed as `Arrow`.
- **Breaking:** On `wasm32-unknown-unknown`, the writer passed to `Gpkg::open_with_writer()`, `HybridVfsBuilder::new()`, or `HybridVfsHandle::replace_writer()` must now implement the new trait `SetLen` in addition to `Write + Seek`, so that the output shrinks with the database (#61). SQLite shrinks the database file when it rolls back a transaction that had grown it, and on `VACUUM`. Previously, the output kept the old pages past the end of the database; SQLite ignores them, but the file was larger than needed and contained data that was rolled back or deleted.
  - Implement `set_len()` for your writer, e.g. with `truncate()` of an OPFS `FileSystemSyncAccessHandle`. It is already implemented for `Cursor<Vec<u8>>`.
  - `BufWriter` can no longer be used, because it tries to write the data of a failed write again, which made it impossible to roll back the change.
  - What the writer already contains is now discarded when a database is created.
- **Breaking:** `ArrowGpkgReader` and `ArrowGpkgAttributeReader` now return a `DATE` column as `Date32`, and a `DATETIME` column as `Timestamp(Microsecond, "UTC")`, instead of strings (#106). They also accept the common variations of the format, such as an offset other than `Z`, or a space instead of `T`. A value that is not a date or a date-time is `GpkgError::InvalidArrowValue`. To read such a column, use `GpkgLayer` or `GpkgAttributeTable`, which still return the values as they are stored.
- **Breaking:** `GpkgError::InvalidArrowValue` has a new field `column`, the name of the column that has the value, and its field `actual` is now a `String` that has the value in addition to its type, e.g. `REAL 1.5` (#106).
- `bool` is now converted from any integer in `Value`, not only from 0 and 1. As in SQLite, 0 is `false`, and the others are `true` (#106).
- `z` or `m` other than `0`, `1`, and `2` is now reported as the new `GpkgError::InvalidAxisRequirement` instead of `InvalidDimension` (#77).
- The message of `GpkgError::UnsupportedDataType` now says the `data_type` "is not supported by this method" instead of "is not supported yet", because `get_layer()` and `get_attribute_table()` return it for tile pyramids, which are supported now.
- `ArrowGpkgWriter::write()` and `ArrowGpkgAttributeWriter::write()` now write each batch in a single transaction, which is much faster on a file. If a batch fails, none of its rows are written, and if it is the first batch, the table is not created. Previously, the rows before the failure were kept.
- Update `rusqlite` to 0.44 (and `sqlite-wasm-rs` to 0.7 on wasm targets). `GpkgError::Sql` now wraps `rusqlite::Error` of this version, and `impl rusqlite::ToSql for Value` follows the new `ToSql::to_sql(&self, Assign)` signature of rusqlite 0.44.
- `Cargo.toml` now declares the minimum supported Rust version, 1.89, which is what `rusqlite` 0.44 needs. The `arrow` feature needs 1.95, because of `geoarrow-array` (#120).
- On wasm targets, `HybridVfsBuilder::register()` and `register_reusable()` now return an error when the VFS name is empty or already registered (a change in `sqlite-wasm-rs` 0.6). Previously, registering the same name again succeeded.
- Inserting and updating features is faster, especially for geometries with many vertices. The geometry is now encoded only once, and its XY bounding box is stored as the envelope in the GeoPackage geometry header (32 bytes per geometry; not for points and empty geometries). `ST_MinX()`, `ST_MaxX()`, `ST_MinY()`, `ST_MaxY()`, and `ST_IsEmpty()`, which the R-tree triggers call for every row, now read the envelope and visit the coordinates only when there is no envelope.
- `GpkgLayer::features_batch()`, `ArrowGpkgReader`, and `ArrowGpkgAttributeReader` now find each batch by the primary key instead of `OFFSET`, so the time to read a layer no longer grows with the square of the number of rows. If the primary key is not an `INTEGER PRIMARY KEY` (which GeoPackage requires) and is NULL in the last row of a full batch, the Arrow readers return an error, because they cannot continue from there (#100).
- Reading from a GeoPackage opened with `Gpkg::open_read_only()` is faster. The connection is now opened with `SQLITE_OPEN_NO_MUTEX`, as `Gpkg::open()` already did, so SQLite no longer takes a mutex on every access to a row or a column (#137).
- `ArrowGpkgReader` and `ArrowGpkgAttributeReader` are faster, because they no longer make a copy of each value before adding it to the record batch (#102).
- `ArrowGpkgWriter` and `ArrowGpkgAttributeWriter` are faster, because they no longer copy each text and blob value before passing it to SQLite, and determine the type of an Arrow column once per batch instead of for every value (#102).
- `ArrowGpkgReader` and `ArrowGpkgAttributeReader` are slightly faster for large texts, BLOBs, and geometries, because they reserve memory for a batch based on the size of the previous one.
- `GpkgFeatureRef::to_owned()` is faster for layers with many columns, because it reserves memory for all the properties at once.

### Fixed

- `ArrowGpkgReader` and `ArrowGpkgAttributeReader` now convert a value of another type than its column, which SQLite allows, if nothing is lost (#106): a whole floating point number in an integer column (SQLite keeps e.g. `1e16` as it is), and a text in a BLOB column. Previously, they returned an error. Any other value, such as `1.5` in an `INTEGER` column, is still `GpkgError::InvalidArrowValue`, not a null. Leave out the column with `new_with_columns()` to read the others.
- `ArrowGpkgReader` and `ArrowGpkgAttributeReader` now read any integer other than 0 in a `BOOLEAN` column as `true`. Previously, those other than 1 were `false` (#106).
- `ArrowGpkgAttributeReader` can now read an attribute table that has no column other than the primary key. Previously, it returned an error.
- `Gpkg::get_layer()` and `Gpkg::get_attribute_table()` no longer fail with `UnsupportedColumnType` when a column has a declared type that GeoPackage does not define, which files written by other tools have (#103). The type is now determined by SQLite's type affinity rules: for example, `VARCHAR(10)` is `ColumnType::Varchar`, and `DOUBLE PRECISION` is `Double`. Common names are matched before that: `BIGINT`, `INT8`, and the like are `Integer`, `BOOL` is `Boolean`, and `NUMERIC` and `DECIMAL` are `Double`. If the type does not tell what the values are, as for `TIMESTAMP`, `JSON`, `INTERVAL`, or no declared type, it is the new `ColumnType::Other`, whose values are returned as they are stored. `ArrowGpkgReader` and `ArrowGpkgAttributeReader` return them as strings, and BLOBs in hexadecimal.
- `Gpkg::get_layer()` no longer fails with `UnsupportedGeometryType` for a layer of a curve type, such as `MULTISURFACE` or `CURVEPOLYGON` (#103). The properties can be read, and so can the geometries that are not curves.
- Parsing a curve now always returns `GpkgError::UnsupportedGeometryType` (#103). Previously, in a `GEOMETRY` layer for example, most types of curves were silently misread as another type, e.g. a CurvePolygon as a LineString. This applies to `geometry()` of `GpkgFeature` and `GpkgFeatureRef`, and the conversions of `Value` and `ValueRef` to `Wkb`.
- A curve that has no envelope in the GeoPackage geometry header, so that its bounding box is unknown, is now left out of the spatial index, `GpkgLayer::extent()`, and `GpkgLayer::features_in_bbox()` (#103). `ST_MinX()` etc. and `ST_IsEmpty()` treat it as an empty geometry. Previously, its bounding box was wrong, or these operations failed for the whole layer.
- `GpkgLayer::insert()` and `GpkgAttributeTable::insert()` now return the new `GpkgError::PrimaryKeyNotAssigned` when the primary key is not declared as `INTEGER PRIMARY KEY` and has no default value, e.g. `INT PRIMARY KEY` or `BIGINT PRIMARY KEY`. SQLite does not assign a value to such a key, so previously, the row was inserted with a NULL key, after which the features of the layer could not be read anymore (#103).
- Reading the features or rows of a table whose primary key is not an integer now returns the new `GpkgError::NonIntegerPrimaryKey` instead of `InvalidColumnType` in `GpkgError::Sql` (#103). The Arrow readers support such keys.
- `GpkgLayer::features_batch()`, `ArrowGpkgReader`, and `ArrowGpkgAttributeReader` no longer skip rows or return them twice when rows are inserted or deleted between two batches (#100).
- Layer, attribute table, and tile pyramid names are now matched ignoring ASCII case, as SQLite does for table names. For a layer created as `points`, `get_layer("POINTS")` now returns it (its `layer_name` is `points`, as registered in `gpkg_contents`), and `create_layer("POINTS", ...)` now returns `LayerAlreadyExists`. Previously, they failed with `QueryReturnedNoRows` and with a raw SQL error (#104).
- Layers with a negative `srs_id`, such as `-1` (undefined Cartesian SRS, which every GeoPackage has), can now be created and opened. Previously, `create_layer()` could not take a negative `srs_id`, and `get_layer()` failed with `IntegralValueOutOfRange` (#86).
- `ArrowGpkgWriter` now accepts a negative SRID, such as `-1`, if it is registered in `gpkg_spatial_ref_sys`, and returns an error for an EPSG code that does not fit in an `i32`. Previously, such a code could be stored as a different number.
- Inserting or updating a feature with a `Rect` now returns `GpkgError::Wkb`. Previously, it succeeded but an empty polygon was stored, because the `wkb` crate (0.9.3) encodes `Rect` incorrectly. Convert it to a polygon first (e.g. `Rect::to_polygon()` of `geo-types`).
- Inserting or updating a feature with a polygon that has interior rings but an empty exterior ring now returns `GpkgError::Wkb`, also when the polygon is in a multipolygon. Previously, it succeeded but the interior rings, and possibly the other polygons of the multipolygon, were lost, because the `wkb` crate (0.9.3) encodes such a polygon incorrectly.
- Reading a TEXT value that is not valid UTF-8 with `GpkgLayer::features()`, `GpkgLayer::features_batch()`, or `GpkgAttributeTable::rows()` now returns an error (`rusqlite::Error::Utf8Error` in `GpkgError::Sql`). Previously, it panicked (#85).
- `GpkgLayer::features_batch()`, `ArrowGpkgReader`, and `ArrowGpkgAttributeReader` now return an error (`SQLITE_CORRUPT` in `GpkgError::Sql`) and end when the primary keys of a damaged GeoPackage are out of order, so that a batch starts or ends at rows that were already read. Previously, they could return the same batch forever. This does not find every damage; the documentation now recommends `PRAGMA integrity_check` for files that you don't trust.
- `ArrowGpkgReader` and `ArrowGpkgAttributeReader` no longer abort the process when the batch size is very large (e.g. `u32::MAX` to read everything at once). Previously, they reserved memory for that many rows, however few the table has.
- `GpkgLayer::features_batch()` and `ArrowGpkgReader::new()` now return the new `GpkgError::InvalidBatchSize` when the batch size is 0. Previously, the iterator yielded empty batches forever. `ArrowGpkgAttributeReader::new()`, which already rejected 0, returns the same error instead of `GpkgError::GeoArrow` (#88).
- `Gpkg::delete_layer()` now works. Previously, it always failed with a SQL syntax error (`near "USING": syntax error`). It also removes everything that refers to the layer, not only the feature table and its R-tree: the rows in `gpkg_contents`, `gpkg_geometry_columns`, and `gpkg_extensions`, and, if the GeoPackage has these tables, the rows in `gpkg_ogr_contents`, `gpkg_data_columns`, `gpkg_metadata_reference` (with the `gpkg_metadata` records that nothing else uses), and `gpkgext_relations`. A layer without an R-tree spatial index can be deleted too. The R-tree is dropped only when its triggers are on the layer's table, so deleting layer `a` (geometry column `b_c`) keeps the R-tree `rtree_a_b_c` of layer `a_b` (geometry column `c`). The deletion runs in a single transaction, so a failure leaves the GeoPackage unchanged.
- `Gpkg::delete_attribute_table()` now removes everything that refers to the table, as `delete_layer()` does: the rows in `gpkg_extensions`, `gpkg_ogr_contents`, `gpkg_data_columns`, `gpkg_metadata_reference` (with the `gpkg_metadata` records that nothing else uses), and `gpkgext_relations`. Previously, these rows were left behind, or the deletion failed with `FOREIGN KEY constraint failed` if one of these tables has a foreign key to `gpkg_contents` (#123).
- Table and column names are now escaped in every SQL statement. Layers, attribute tables, and columns whose names need quoting (for example, `my-layer`, `a"b`, or `it's`) can now be created, read, written, and deleted. Previously, `create_layer()` failed on a name like `my-layer` and left a table without an R-tree behind, names containing a quote failed in most operations, and a crafted name (for example, in a GeoPackage from an untrusted source) could run additional SQL.
- An unknown layer or table name is now reported as the new `GpkgError::TableNotFound` (#89). Previously, `Gpkg::get_layer()`, `get_attribute_table()`, `delete_layer()`, and `delete_attribute_table()` returned `rusqlite::Error::QueryReturnedNoRows` in `GpkgError::Sql`, so code that matches on it needs to be changed. A layer that is in `gpkg_contents` but not in `gpkg_geometry_columns`, which was reported in the same way, is now `GpkgError::MissingGeometryColumn`.
- `Gpkg::get_layer()` and `Gpkg::get_attribute_table()` now return the new `GpkgError::MissingTable` when the table is registered in `gpkg_contents` but does not exist in the database (for example, a layer registered in `gpkg_contents` whose table is missing). Previously, they returned `MissingPrimaryKeyColumn`, which wrongly suggested a table without a primary key.
- `Gpkg::get_layer()` and `Gpkg::get_attribute_table()` now return `GpkgError::NotATable` for a layer or an attribute table defined as an SQL view, which this crate does not support (#152). Previously, they returned `MissingPrimaryKeyColumn`, which wrongly suggested that the view was invalid. `list_layers()` and `list_attribute_tables()` still list the views.
- `Gpkg::create_layer()`, `Gpkg::create_attribute_table()`, `Gpkg::delete_attribute_table()`, and the initialization of a new GeoPackage now each run in a single transaction, so a failure leaves the GeoPackage unchanged. Previously, the steps before the failure were kept. For example, when the name of the R-tree conflicted with that of another layer, `create_layer()` returned an error but left a layer without a spatial index, and a retry returned `LayerAlreadyExists` (#87).
- Layers whose Z or M values are optional (`z` or `m` is `2` in `gpkg_geometry_columns`) can now be opened. Previously, `get_layer()` failed with `InvalidDimension`. Use `Wkb::dimension()` to get the dimension of each geometry (#77).
- `ArrowGpkgWriter` now declares the geometry type of the layer as `GEOMETRY`, because the layer can contain geometries of any type. Previously, it was declared as `GEOMETRYCOLLECTION`, even if the layer contained only points, for example.
- `ArrowGpkgWriter` now sets `z` or `m` in `gpkg_geometry_columns` to `2` (optional) when it writes a geometry with Z or M values. Previously, the layer was always declared as XY, which contradicted such geometries. Layers with only XY geometries are still declared as XY.
- `ArrowGpkgWriter` now converts EWKB to ISO WKB. Previously, EWKB was stored as it was, which GeoPackage doesn't allow.
- `ArrowGpkgWriter` now rejects WKB of unsupported geometry types, such as curves, with `GpkgError::UnsupportedGeometryType`. Previously, it could store a truncated geometry without an error.
- A `Gpkg` created by `Gpkg::from_bytes()` can now be written to. Previously, inserting or updating features failed with `no such function: ST_IsEmpty` because the spatial SQL functions were not registered on it (#57).
- `Gpkg::from_bytes()` now loads GeoPackages saved in WAL mode (for example, files written by GDAL or QGIS, or `to_bytes()` of such a file). Previously, it returned a `Gpkg` on which every query failed with `unable to open database file`. The loaded database uses a rollback journal instead (#57).
- `ArrowGpkgReader` now looks up the CRS of the layer in `gpkg_spatial_ref_sys`. Previously, it took the `srs_id` for an EPSG code, so a layer with, for example, `srs_id = 3857` and a local definition was reported as EPSG:3857. If the organization is not `EPSG`, or the EPSG code is unknown, the CRS is now the stored definition, or the authority and code (for example, `ESRI:54009`) if the definition is `undefined`. The undefined SRSs have no CRS. As a result, `ArrowGpkgWriter`, which supports only EPSG codes and `OGC:CRS84`, now returns an error for batches read from a layer with a CRS of another authority; previously, it could register the `srs_id` as an EPSG code (#95).
- `ArrowGpkgWriter` now writes a geometry column without a CRS with `srs_id` 0 (undefined geographic SRS). Previously, it returned an error (#91).
- `ArrowGpkgWriter` now writes a geometry column in `OGC:CRS84`, the default CRS of GeoParquet, with `srs_id` 4326. Previously, it returned an error (#91).
- Building for `wasm32-wasip1` or `wasm32-unknown-emscripten` no longer pulls in `sqlite-wasm-rs`. The wasm-specific API (`vfs`, `HybridVfsBuilder`, `HybridVfsHandle`, `Gpkg::open_with_writer()`) and the `opfs-sahpool` default of `Gpkg::open()` and `Gpkg::open_read_only()` are now enabled only on `wasm32-unknown-unknown`, the target on which `rusqlite` uses `sqlite-wasm-rs`. Previously, these targets compiled a second SQLite alongside `rusqlite`'s, and linking failed on `wasm32-unknown-emscripten` (#62).
- Empty geometries are now written with the empty geometry flag in the GeoPackage geometry header. Previously, the flag was not set, so readers that rely on it (e.g. `ST_IsEmpty()` of GDAL) took them for non-empty (#96). A point whose coordinates are all NaN, which is how WKB encodes an empty point, is an empty geometry too.
- `ArrowGpkgWriter` and `ArrowGpkgAttributeWriter` now return `GpkgError::ValueOutOfRange` for a `UInt64` value above `i64::MAX`. Previously, it was silently stored as a negative number (#98).
- `ArrowGpkgWriter` now writes a null geometry as NULL. Previously, it returned `GpkgError::NullGeometryValue`, so a layer read with `ArrowGpkgReader` could not always be written back (#93).
- `ArrowGpkgWriter::write()` and `ArrowGpkgAttributeWriter::write()` now return the new `GpkgError::ArrowSchemaMismatch` when the columns of a batch differ from those of the first batch in number, name, order, or type, or when the CRS of the geometry column differs. Arrow types that are stored in the same way, such as `Utf8` and `LargeUtf8`, can still be mixed. Previously, a batch with fewer columns caused a panic, a batch with the columns in another order was written into the wrong columns, and geometries with another CRS were stored with the `srs_id` of the first batch (#90).
- `Gpkg::open()` now creates the GeoPackage tables when the database is empty, instead of when the path does not exist (#97).
  - An existing empty file is now initialized. Previously, it was opened as it was, and every call failed with `no such table: gpkg_contents`.
  - An SQLite database that has tables but is not a GeoPackage is now rejected with the new `GpkgError::NotAGeoPackage`, and a file that is not an SQLite database with `GpkgError::Sql`. Previously, `open()` succeeded, and the calls after it failed.
  - On `wasm32-unknown-unknown`, an existing database (e.g. on OPFS) can now be opened again. Previously, this failed with `table gpkg_spatial_ref_sys already exists`, because `Path::exists()` is always false there. This also applies to `HybridVfsHandle::open_gpkg()`, which returns `GpkgError::Vfs` while another database is open on the same VFS, because the VFS does not lock files.
  - `HybridVfsHandle::replace_writer()` now drops the files that the VFS holds in memory, so that opening the same filename again writes a complete file to the new writer. A `Gpkg` that is still alive can no longer be used after it.
  - Several connections can now open the same new file at once. Previously, all but one could fail.
- `ArrowGpkgWriter` now takes only a column with a GeoArrow extension type as the geometry column. Previously, it took the first column with any extension type, so a batch with, for example, an `arrow.json` column before the geometry column could not be written. The encodings that are not supported (`geoarrow.wkt` and `geoarrow.box`) are now reported from the schema, before the layer is created; previously, a batch without rows created an empty layer (#92).
- `ArrowGpkgWriter` now returns `GpkgError::UnsupportedCrs` for an EPSG code that is neither known to `epsg-utils` nor registered in `gpkg_spatial_ref_sys`. Previously, any number was registered as an EPSG code. For a known code, it now stores the WKT2 in the `definition_12_063` column, which it adds if needed (the `gpkg_crs_wkt` extension). Previously, the only definition was `undefined` (#94).
- Writing features now updates the layer's extent (`min_x`, `min_y`, `max_x`, and `max_y`) and `last_change` in `gpkg_contents`, so that other tools can zoom to the layer without scanning it. Previously, the extent was always NULL, and `last_change` stayed at the time when the layer was created (#107).
  - `GpkgLayer::insert()`, `GpkgLayer::update()`, and `ArrowGpkgWriter` grow the extent to include the new geometries. They don't shrink it when a geometry is replaced. `GpkgLayer::bulk_write()` and `GpkgLayer::rebuild_spatial_index()` set the exact extent, and `GpkgLayer::truncate()` clears it. Infinite coordinates are left out.
  - If a layer has features but no extent, such as one written by an older version of this crate, the first write reads all of its geometries to compute it.
- On `wasm32-unknown-unknown`, running out of memory while writing through `Gpkg::open_with_writer()` or `HybridVfsBuilder` now returns `GpkgError::Sql` with the SQLite error code `SQLITE_NOMEM`, and the failed write is rolled back. Previously, it aborted the whole wasm instance. Growing the database also no longer needs a second, larger allocation to copy it to, so larger GeoPackages fit in memory (#64).
- On `wasm32-unknown-unknown`, a rollback that fails in the hybrid VFS, because the writer returns an error, is now tried again on the next access. Previously, it was silently given up, so the changes that should have been rolled back could stay in the database and in the output (#61).
- On `wasm32-unknown-unknown`, the hybrid VFS (`HybridVfsBuilder`) now reports `SQLITE_IOERR_DELETE_NOENT` when SQLite deletes a file that does not exist, as the VFSes of SQLite do. Previously, it reported `SQLITE_IOERR_DELETE`, which means that deleting an existing file failed (#63).
- On `wasm32-unknown-unknown`, the writer passed to `Gpkg::open_with_writer()` or `HybridVfsBuilder::open_gpkg()` is now flushed and dropped when the `Gpkg` and its layers and tables are all dropped, or when opening fails. The copy of the database in memory is freed, too. Previously, both were kept until the next call, so a writer that releases a resource in `Drop`, such as an OPFS sync access handle, kept it (#116). A VFS registered with `HybridVfsBuilder::register()` or `register_reusable()` still keeps them, so that the same filename can be opened again; `HybridVfsHandle::replace_writer()` drops them.

## [v0.0.8] (2026-05-02)

### Added

- Support non-spatial attribute tables (`data_type = 'attributes'` in `gpkg_contents`, GeoPackage spec Section 2.4). To distinguish
  attribute table from feature tables, the corresponding new types and methods are added. 
  - New types: `GpkgAttributeTable`, `GpkgAttributeRow`.
  - New `Gpkg` methods: `create_attribute_table()`, `get_attribute_table()`, `delete_attribute_table()`, `list_attribute_tables()` (#34).
  - Add `ArrowGpkgAttributeReader` and `ArrowGpkgAttributeWriter` for Arrow integration with attribute tables (feature = `arrow`) (#34).

### Changed

- `list_layers()` now returns only feature layers (`data_type = 'features'`). Previously it returned all `gpkg_contents` rows. Use the new `list_attribute_tables()` for attribute tables (#34).
- `get_layer()` and `delete_layer()` now return a clear error when called on an attribute table or unsupported data type (e.g., tiles) (#34).

### Fixed

- Comply with the GeoPackage specification.
  - Set `PRAGMA application_id` to `0x47504B47` ("GPKG") when creating a new GeoPackage, as required by the spec (#28).
  - Set `PRAGMA user_version` to `10400` (spec version 1.4.0) when creating a new GeoPackage (#28).
  - Register RTree spatial indexes in `gpkg_extensions` so other readers can discover them (#29).
- `create_layer()` now checks all `gpkg_contents` entries for name collisions, not just feature layers (#34).
- Fix various bugs around the VFS implementation for Wasm.
  - Reset the Hybrid VFS's in-memory file map when `Gpkg::open_with_writer`
    reuses the cached default VFS, so a second call no longer reopens the
    previous database and fails `initialize_gpkg` with `table
    gpkg_spatial_ref_sys already exists`.
  - Forward Hybrid VFS writes to the user-supplied writer at the correct offset.
    SQLite writes pages at arbitrary offsets, but the previous implementation
    called `write_all` without seeking, so pages were appended in write-order
    and the resulting file was unusable as a GeoPackage. The writer bound on
    `Gpkg::open_with_writer`, `HybridVfsBuilder::new`, and
    `HybridVfsHandle::replace_writer` is now `Write + Seek`.

## [v0.0.7] (2026-04-05)

### Added

- Add `ArrowGpkgWriter` for writing Arrow `RecordBatch`es into a GeoPackage layer (feature = `arrow`). Note that this feature is incomplete; when the writer auto-registers a new SRS entry, the `definition` column in `gpkg_spatial_ref_sys` is set to `"undefined"` because we lack a WKT1 source.

## [v0.0.6] (2026-04-03)

### Added

- Add `ColumnType::Blob` for raw binary data columns. Previously, `BLOB` columns were incorrectly mapped to `ColumnType::Geometry`; they are now correctly distinguished (#22).

## [v0.0.5] (2026-04-02)

### Added

- Support `DATE` and `DATETIME` column types as defined in the GeoPackage specification. Values are stored as ISO 8601 TEXT (`YYYY-MM-DD` for DATE, `YYYY-MM-DDTHH:MM:SS.SSSZ` for DATETIME) and represented as `Value::Text` at the value level.

## [v0.0.4] (2026-02-14)

### Added

- Add `Gpkg::open_with_writer()` for wasm targets. This uses the crate's Hybrid VFS implementation under the hood and is intended for browser workflows that provide a writer such as an OPFS-backed file handle.
  Example:
  ```rust
  use rusqlite_gpkg::Gpkg;
  // `opfs_file` is a writer wrapper around `FileSystemSyncAccessHandle`.
  let gpkg = Gpkg::open_with_writer("demo.sqlite", opfs_file)?;
  # Ok::<(), rusqlite_gpkg::GpkgError>(())
  ```
- Define finer-grained `GpkgError` enum variants so callers can handle failure modes more precisely.

<!-- next-url -->
[Unreleased]: https://github.com/yutannihilation/rusqlite-gpkg/compare/v0.0.8...HEAD
[v0.0.8]: https://github.com/yutannihilation/rusqlite-gpkg/compare/v0.0.7...v0.0.8
[v0.0.7]: https://github.com/yutannihilation/rusqlite-gpkg/compare/v0.0.6...v0.0.7
[v0.0.6]: https://github.com/yutannihilation/rusqlite-gpkg/compare/v0.0.5...v0.0.6
[v0.0.5]: https://github.com/yutannihilation/rusqlite-gpkg/compare/v0.0.4...v0.0.5
[v0.0.4]: https://github.com/yutannihilation/rusqlite-gpkg/compare/v0.0.3...v0.0.4
