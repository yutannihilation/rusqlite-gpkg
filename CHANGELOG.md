# Changelog

<!-- next-header -->
## [Unreleased] (ReleaseDate)

This release has many breaking changes. "Breaking changes" below tells how to update your code for each of them.

### Breaking changes

#### Reading the metadata of a layer or a table

- The fields of `GpkgLayer` and `GpkgAttributeTable` are now private. Read them with the methods of the same names (#113).

  ```rust
  // Before
  let srs_id = layer.srs_id;
  // After
  let srs_id = layer.srs_id();
  ```

- The metadata of a layer has new types, both in `GpkgLayer` and in `GpkgLayerMetadata`:
  - `geometry_type` is a `GeometryTypeSpec` instead of `wkb::reader::GeometryType`. It is `Any` for a `GEOMETRY` layer, which could not be told apart from `GEOMETRYCOLLECTION` before, `Only(geometry_type)` for a specific type, and `Other` for a type that this crate does not support, such as `MULTISURFACE`.
  - `geometry_dimension` is a `DimensionSpec` instead of `wkb::reader::Dimension`, because Z and M can be optional in GeoPackage (#77). `Dimension::try_from(spec)` converts it, and fails if Z or M is optional.
  - `srs_id` is an `i32` instead of a `u32`, because it can be negative, e.g. `-1` (#86).

#### Creating a layer

- `Gpkg::create_layer()` takes a `DimensionSpec` instead of a `wkb::reader::Dimension`: replace `Dimension::Xy` with `DimensionSpec::xy()`, and likewise for `xyz()`, `xym()`, and `xyzm()`. Its `srs_id` is now an `i32`. The `geometry_type` argument does not need to change; it also accepts `GeometryTypeSpec::Any` now, to create a `GEOMETRY` layer.

  ```rust
  // Before
  gpkg.create_layer("points", "geom", GeometryType::Point, Dimension::Xy, 4326, &columns)?;
  // After
  gpkg.create_layer("points", "geom", GeometryType::Point, DimensionSpec::xy(), 4326, &columns)?;
  ```

#### Writing features and rows

- `insert()` of `GpkgLayer` and `GpkgAttributeTable` now returns the ID of the new feature or row as `i64`, and `update()` returns whether a feature or row with the given ID existed (#108). A function that returned the result of one of them as `Result<()>` needs `?; Ok(())`.

  ```rust
  let id = layer.insert(Point::new(1.0, 2.0), params!["alpha"])?;
  let existed = layer.update(Point::new(1.0, 2.5), params!["alpha"], id)?;
  ```

  As `insert()` must return an ID, it now returns an error if SQLite skips the row (`ON CONFLICT IGNORE`, or a trigger with `RAISE(IGNORE)`), or if the primary key of the table is not an integer. Neither happens in a table that this crate created.

- `GpkgLayer::insert()` and `update()` now reject a geometry that does not match what the layer declares, with `GpkgError::GeometryTypeMismatch` or `GeometryDimensionMismatch` (#110). Previously, it was written, and the file contradicted its own `gpkg_geometry_columns`.
  - To mix geometries in a layer, create it with `GeometryTypeSpec::Any`, or with optional Z and M (`DimensionSpec::from_zm(2, 2)?`).
  - The layers that `ArrowGpkgWriter` of v0.0.8 or older wrote are declared as `GEOMETRYCOLLECTION` without Z and M, whatever they contain, so e.g. a point can no longer be inserted into them. Either copy the layer with `ArrowGpkgReader` and `ArrowGpkgWriter`, which now declares it as `GEOMETRY`, or change the declaration with SQL:

    ```sql
    UPDATE gpkg_geometry_columns SET geometry_type_name = 'GEOMETRY', z = 2, m = 2 WHERE table_name = '<layer>';
    ```

  - `ArrowGpkgWriter` is not affected.

- `GpkgLayer::insert()` and `update()` have one more type parameter, because they now also accept an `Option` of a geometry (see "Added"). This only matters if you specify the type parameters: replace `insert::<Point, _>` with `insert::<Point, _, _>`.

#### `Value`

- `Value` now implements `TryFrom` instead of `From` for `u64` and `usize`, and returns `GpkgError::ValueOutOfRange` for a value above `i64::MAX`, which SQLite cannot store (#98). Previously, such a value silently became a negative number. This also affects `params!`:

  ```rust
  // Before
  layer.insert(point, params![n])?;
  // After
  layer.insert(point, params![Value::try_from(n)?])?;
  ```

- `Value` now implements `rusqlite::types::FromSql` instead of `From<rusqlite::types::ValueRef>`, because the conversion can fail (#85). Replace `Value::from(value_ref)` with `Value::column_result(value_ref)?`, or read the column with `row.get::<_, Value>(idx)?`.
- `Option<T>` is now converted from an owned `Value` if `T` implements `TryFrom<Value>`, not `TryFrom<&Value>` (#112). This only affects types of your own that implement just the latter.

#### Errors

- `GpkgError` is now `#[non_exhaustive]`, so a `match` on it needs a wildcard arm (#114). In return, a new variant is no longer a breaking change.
- An unknown layer or table name is now `GpkgError::TableNotFound` (#89). Previously, `get_layer()`, `get_attribute_table()`, `delete_layer()`, and `delete_attribute_table()` returned `rusqlite::Error::QueryReturnedNoRows` in `GpkgError::Sql`.

  ```rust
  match gpkg.get_layer("points") {
      Err(GpkgError::TableNotFound { .. }) => { /* no such layer */ }
      // ...
  }
  ```

- `ColumnType` has a new variant `Other`, for a column whose declared type does not tell what the values are, such as `JSON` (see "Fixed"). An exhaustive `match` on `ColumnType` needs an arm for it (#103).
- `GpkgError::GeoArrow` now wraps `geoarrow_schema::error::GeoArrowError` instead of a `String`. The errors that don't come from GeoArrow have variants of their own, such as `UnsupportedArrowType`, `UnsupportedGeometryEncoding`, and `UnsupportedCrs` (#114).
- `GpkgError::InvalidArrowValue` has a new field `column`, and its field `actual` is now a `String` (#106).
- Several other failures are reported as more specific variants than before, e.g. `MissingTable`, `NotATable` (an SQL view), `NonIntegerPrimaryKey`, `InvalidAxisRequirement`, and `InvalidBatchSize`.

#### Arrow readers (the `arrow` feature)

- The record batches of `ArrowGpkgReader` and `ArrowGpkgAttributeReader` now contain the primary key, as the first column (#105). The other columns are shifted by one; the geometry is still the last one.
  - To get the same batches as before, remove the column, e.g. with `RecordBatch::remove_column(0)`.
  - The Arrow writers store this column as the ID of the new table, so copying a layer now keeps the IDs. The column is recognized by the field metadata `rusqlite_gpkg:primary_key` = `true`, not by its name. Writing the same ID twice is an error, so remove the column to write batches whose IDs overlap, e.g. those of two layers.
- `DATE` and `DATETIME` columns are now read as `Date32` and `Timestamp(Microsecond, "UTC")` instead of strings (#106). A value that is not a date or a date-time is `GpkgError::InvalidArrowValue`; to read such a column, use `GpkgLayer` or `GpkgAttributeTable`, which still return the text as it is stored.

#### Wasm (`wasm32-unknown-unknown`)

- The writer passed to `Gpkg::open_with_writer()`, `HybridVfsBuilder::new()`, or `HybridVfsHandle::replace_writer()` must now implement the new trait `SetLen` in addition to `Write + Seek` (#61). SQLite shrinks the database on a rollback and on `VACUUM`; previously, the output kept the old pages past the end.

  ```rust
  // For a wrapper around an OPFS `FileSystemSyncAccessHandle`
  impl SetLen for OpfsFile {
      fn set_len(&mut self, len: u64) -> std::io::Result<()> {
          self.file.truncate_with_f64(len as f64).map_err(to_io_error)
      }
  }
  ```

  It is already implemented for `Cursor<Vec<u8>>`. `BufWriter` can no longer be used, because it writes the data of a failed write again, which made a rollback impossible.
- What the writer already contains is now discarded when a database is created.
- `HybridVfsBuilder::register()` and `register_reusable()` now return an error if the VFS name is empty or already registered.
- The wasm-specific API is now available only on `wasm32-unknown-unknown`, not on `wasm32-wasip1` and `wasm32-unknown-emscripten`, which use the SQLite of `rusqlite` (#62).

#### Dependencies

- `rusqlite` is updated to 0.44 (and `sqlite-wasm-rs` to 0.7). `GpkgError::Sql` wraps the `rusqlite::Error` of this version, so update `rusqlite` in your `Cargo.toml` as well if you use it directly.
- The minimum supported Rust version is now declared: 1.89, and 1.95 with the `arrow` feature (#120).

### Added

- **Tile pyramids**, i.e. raster data stored as image tiles (#23). `Gpkg::create_tile_pyramid()`, `get_tile_pyramid()`, `list_tile_pyramids()`, and `delete_tile_pyramid()` manage them, and a `GpkgTilePyramid` reads and writes the tiles as PNG, JPEG, or WebP bytes.

  ```rust
  let tile_matrix_set = TileMatrixSet::for_raster(4326, extent, (512, 512), 256)?;
  let pyramid = gpkg.create_tile_pyramid("imagery", &tile_matrix_set)?;
  pyramid.put_tile(1, 0, 0, &png)?;
  let tile = pyramid.tile(1, 0, 0)?;
  ```

  - `TileMatrixSet::for_raster()` lays out the zoom levels of a raster the way GDAL does, and `TileMatrixSet::web_mercator()` those of web map tiles (XYZ tiles, MBTiles).
  - The new optional feature `image` decodes and encodes tiles as `image::DynamicImage` (`GpkgTilePyramid::decode_tile()`, `put_image()`, and `GpkgTile::decode()`) (#75).

- **Bulk writes.** `GpkgLayer::bulk_write()` runs a closure in one transaction and builds the R-tree spatial index once at the end, instead of updating it on every write. This is several times faster for many features. If the closure fails, everything is rolled back.

  ```rust
  layer.bulk_write(|| {
      for point in &points {
          layer.insert(*point, params!["alpha"])?;
      }
      Ok(())
  })?;
  ```

  - `ArrowGpkgWriter::write_all()` does the same for all the batches of a `RecordBatchReader`.
  - `GpkgLayer::rebuild_spatial_index()` rebuilds the index alone.

- **Spatial queries and layer statistics** (#111). `GpkgLayer::features_in_bbox([min_x, min_y, max_x, max_y])` returns the features whose bounding box intersects the given one, using the spatial index. `feature_count()` returns the number of features, and `extent()` the bounding box of all of them.

- **Reading features without collecting them** (#138). `GpkgLayer::for_each_feature()` calls a closure for each feature. It passes a `GpkgFeatureRef`, which borrows from the current row: nothing is allocated per feature, and a property is only read when it is asked for.

  ```rust
  layer.for_each_feature(|feature| {
      let name: &str = feature.property("name")?.try_into()?;
      let geometry = feature.geometry()?;
      Ok(())
  })?;
  ```

  - `ValueRef` is the borrowed counterpart of `Value`, and `GpkgFeatureRef::to_owned()` makes a `GpkgFeature`.
  - `try_for_each_feature()` is for a closure that returns an error type of its own. `for_each_feature_in_bbox()` and `try_for_each_feature_in_bbox()` visit the features in a bounding box.

- **Reading only some of the columns** (#141). `GpkgLayer::select_columns(&["name"])` returns a `GpkgLayerReader`, which has the same methods for reading features as the layer. The other columns are not read from the database, which is several times faster for a layer with many columns or long values. `ArrowGpkgReader::new_with_columns()` and `ArrowGpkgAttributeReader::new_with_columns()` do the same for Arrow.

- **Deleting features and rows** (#109). `GpkgLayer::delete()` and `GpkgAttributeTable::delete()` delete the feature or row with the given ID, and return whether it existed.

- **NULL geometries** (#93). `GpkgLayer::insert()` and `update()` also accept an `Option` of a geometry, and write `None` as NULL. `None` alone needs a type, e.g. `None::<Point>`. `ArrowGpkgWriter` writes a null geometry as NULL, too.

- **The extent of a layer in `gpkg_contents`** (#107). Writing features now updates `min_x`, `min_y`, `max_x`, `max_y`, and `last_change`, so that other tools can zoom to the layer without scanning it. Previously, the extent was always NULL.

- More conversions of `Value` (#112): to `Option<String>` and `Option<&str>` for nullable text columns, and from and to `Vec<u8>` and `&[u8]` for blobs, so `params!` can take a blob.

- `GpkgFeature::property_ref()` returns a property as `&Value`, without the clone that `property()` makes. `GpkgLayer::property_index()` returns the position of a property, for a loop over many features (#142).

- The Arrow writers (the `arrow` feature) accept more data types:
  - `ArrowGpkgWriter` accepts the native GeoArrow types (`geoarrow.point`, `geoarrow.polygon`, `geoarrow.geometry`, and so on), and WKB in a `BinaryView`, which DataFusion uses for the WKB in Parquet files.
  - `Date32` and `Timestamp` columns are stored as `DATE` and `DATETIME` (#106). A timestamp is stored in UTC, and one without a time zone is regarded as UTC.

### Changed

- Reading and writing are faster in many places. Above all, `GpkgLayer::features_batch()` and the Arrow readers find each batch by the primary key instead of `OFFSET`, so the time to read a layer no longer grows with the square of the number of rows (#100).
- Geometries are now written with their XY bounding box as the envelope in the GeoPackage geometry header (32 more bytes per geometry; not for points and empty geometries).
- `ArrowGpkgWriter::write()` and `ArrowGpkgAttributeWriter::write()` now write each batch in a transaction. If a batch fails, none of its rows are written. Previously, the rows before the failure were kept.
- The names of layers, attribute tables, and tile pyramids are now matched ignoring ASCII case, as SQLite does for table names. `get_layer("POINTS")` returns a layer created as `points` (#104).
- `bool` is now converted from any integer in `Value`: 0 is `false`, and the others are `true`, as in SQLite (#106).

### Fixed

- `Gpkg::delete_layer()` now works. Previously, it always failed with a SQL syntax error. It and `delete_attribute_table()` now also remove the rows that refer to the table in the other tables of the GeoPackage, e.g. `gpkg_extensions` (#123).
- Table and column names are now escaped in every SQL statement. Names such as `my-layer` or `it's` can be used, and a crafted name in a GeoPackage from an untrusted source can no longer run additional SQL.
- More of the GeoPackages written by other tools can be opened:
  - Columns whose declared type GeoPackage does not define, such as `VARCHAR(10)`, `BIGINT`, or `JSON`. The type is determined by SQLite's type affinity rules, or is the new `ColumnType::Other` (#103).
  - Layers of a curve type, such as `MULTISURFACE`. The properties and the geometries that are not curves can be read; a curve is `GpkgError::UnsupportedGeometryType`. Previously, some curves were silently misread as another type (#103).
  - Layers whose Z or M values are optional (#77), and layers with a negative `srs_id`, such as `-1` (#86).
- `Gpkg::open()` now initializes an existing empty file, and rejects an SQLite database that is not a GeoPackage with the new `GpkgError::NotAGeoPackage`. Previously, it opened them as they were, and the calls after it failed (#97).
- A `Gpkg` created by `Gpkg::from_bytes()` can now be written to, and `from_bytes()` can load a GeoPackage saved in WAL mode, as GDAL and QGIS write them (#57).
- `Gpkg::create_layer()`, `create_attribute_table()`, and `delete_attribute_table()` now run in a single transaction, so a failure leaves the GeoPackage unchanged (#87).
- `insert()` now returns the new `GpkgError::PrimaryKeyNotAssigned` for a table whose primary key SQLite does not assign, e.g. `INT PRIMARY KEY`. Previously, the row was inserted with a NULL key, after which the table could not be read anymore (#103).
- Empty geometries are now written with the empty geometry flag in the GeoPackage geometry header, which e.g. `ST_IsEmpty()` of GDAL relies on (#96).
- Inserting a `Rect`, or a polygon that has interior rings but an empty exterior ring, now returns `GpkgError::Wkb`. Previously, a wrong geometry was stored without an error, because the `wkb` crate encodes them incorrectly. Convert a `Rect` to a polygon first.
- Reading a TEXT value that is not valid UTF-8 now returns an error instead of panicking (#85).
- `GpkgLayer::features_batch()` and the Arrow readers no longer skip rows or return them twice when rows are inserted or deleted between two batches (#100). A batch size of 0 is now `GpkgError::InvalidBatchSize` instead of an endless iterator (#88), and a very large one no longer aborts the process.
- The layers that `ArrowGpkgWriter` writes now comply with the GeoPackage specification: the layer is declared as `GEOMETRY`, with optional Z or M if a geometry has them, and EWKB is converted to ISO WKB. Curves and a `UInt64` above `i64::MAX` are rejected instead of being stored incorrectly (#98).
- The Arrow writers now return the new `GpkgError::ArrowSchemaMismatch` when the columns or the CRS of a batch differ from those of the first batch. Previously, this could panic or write values into the wrong columns (#90).
- The Arrow integration handles the CRS correctly:
  - `ArrowGpkgReader` looks up the CRS of the layer in `gpkg_spatial_ref_sys`, instead of taking the `srs_id` for an EPSG code (#95).
  - `ArrowGpkgWriter` accepts a geometry column without a CRS (`srs_id` 0) and one in `OGC:CRS84` (`srs_id` 4326) (#91). It stores the WKT2 definition of a known EPSG code, and returns `GpkgError::UnsupportedCrs` for an unknown one instead of registering any number as an EPSG code (#94).
  - `ArrowGpkgWriter` takes only a column with a GeoArrow extension type as the geometry column, not one with any extension type (#92).
- The Arrow readers now convert a value of another type than its column, which SQLite allows, if nothing is lost, e.g. a whole floating point number in an `INTEGER` column. Previously, they returned an error (#106). `ArrowGpkgAttributeReader` can now read a table that has no column other than the primary key.
- On `wasm32-unknown-unknown`, several bugs of the hybrid VFS are fixed: an existing database, e.g. on OPFS, can be opened again (#97), running out of memory returns `SQLITE_NOMEM` instead of aborting the wasm instance (#64), a failed rollback is tried again (#61), and the writer is flushed and dropped when the `Gpkg` is dropped (#116).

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
