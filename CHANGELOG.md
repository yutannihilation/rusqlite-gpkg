# Changelog

<!-- next-header -->
## [Unreleased] (ReleaseDate)

### Changed

- Update `rusqlite` to 0.43 (and `sqlite-wasm-rs` to 0.6 on wasm targets). `GpkgError::Sql` now wraps `rusqlite::Error` of this version.
- On wasm targets, `HybridVfsBuilder::register()` and `register_reusable()` now return an error when the VFS name is empty or already registered (a change in `sqlite-wasm-rs` 0.6). Previously, registering the same name again succeeded.

### Fixed

- `Gpkg::delete_layer()` now works. Previously, it always failed with a SQL syntax error (`near "USING": syntax error`). It also removes everything that refers to the layer, not only the feature table and its R-tree: the rows in `gpkg_contents`, `gpkg_geometry_columns`, and `gpkg_extensions`, and, if the GeoPackage has these tables, the rows in `gpkg_ogr_contents`, `gpkg_data_columns`, `gpkg_metadata_reference` (with the `gpkg_metadata` records that nothing else uses), and `gpkgext_relations`. A layer without an R-tree spatial index can be deleted too. The R-tree is dropped only when its triggers are on the layer's table, so deleting layer `a` (geometry column `b_c`) keeps the R-tree `rtree_a_b_c` of layer `a_b` (geometry column `c`). The deletion runs in a single transaction, so a failure leaves the GeoPackage unchanged.
- Table and column names are now escaped in every SQL statement. Layers, attribute tables, and columns whose names need quoting (for example, `my-layer`, `a"b`, or `it's`) can now be created, read, written, and deleted. Previously, `create_layer()` failed on a name like `my-layer` and left a table without an R-tree behind, names containing a quote failed in most operations, and a crafted name (for example, in a GeoPackage from an untrusted source) could run additional SQL.
- A `Gpkg` created by `Gpkg::from_bytes()` can now be written to. Previously, inserting or updating features failed with `no such function: ST_IsEmpty` because the spatial SQL functions were not registered on it (#57).
- `Gpkg::from_bytes()` now loads GeoPackages saved in WAL mode (for example, files written by GDAL or QGIS, or `to_bytes()` of such a file). Previously, it returned a `Gpkg` on which every query failed with `unable to open database file`. The loaded database uses a rollback journal instead (#57).
- Building for `wasm32-wasip1` or `wasm32-unknown-emscripten` no longer pulls in `sqlite-wasm-rs`. The wasm-specific API (`vfs`, `HybridVfsBuilder`, `HybridVfsHandle`, `Gpkg::open_with_writer()`) and the `opfs-sahpool` default of `Gpkg::open()` and `Gpkg::open_read_only()` are now enabled only on `wasm32-unknown-unknown`, the target on which `rusqlite` uses `sqlite-wasm-rs`. Previously, these targets compiled a second SQLite alongside `rusqlite`'s, and linking failed on `wasm32-unknown-emscripten` (#62).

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
