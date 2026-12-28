# Repository Guidelines

## Project Structure & Module Organization
- `src/lib.rs` exposes the library entry point, public re-exports, and crate-level docs.
- `src/error.rs` defines `GpkgError` and the crate `Result` type.
- `src/types.rs` defines shared GeoPackage types (`Value`, column specs, metadata).
- `src/conversions.rs` handles conversions between rusqlite values, GeoPackage values, and WKB.
- `src/bounds.rs` computes the XY bounding box of geometries.
- `src/ogc_sql.rs` holds GeoPackage SQL schema constants and query builders.
- `src/sql_functions.rs` registers SQLite spatial helper functions.
- `src/rtree.rs` builds the R-tree spatial index in bulk, writing SQLite's R-tree shadow tables directly.
- `src/gpkg/` implements the core GeoPackage API:
  - `src/gpkg/gpkg.rs` manages connections and high-level Gpkg operations.
  - `src/gpkg/layer.rs` models layers and layer-level CRUD.
  - `src/gpkg/layer_reader.rs` reads the features of a layer, all the property columns or a selection of them (`GpkgLayerReader`).
  - `src/gpkg/feature.rs` models features and feature-level access.
  - `src/gpkg/feature_ref.rs` models features that borrow from the current row (`GpkgFeatureRef`, `ValueRef`), used by `GpkgLayer::for_each_feature()`.
  - `src/gpkg/maybe_geometry.rs` defines `MaybeGeometry`, a geometry or an `Option` of one, which `GpkgLayer::insert()` and `update()` accept.
  - `src/gpkg/batch_iterator.rs` provides batched feature iteration.
  - `src/gpkg/paged_query.rs` reads a table in pages by primary key, for the batched readers.
  - `src/gpkg/tile_pyramid.rs` models tile pyramids (raster tiles) and tile-level access.
  - `src/gpkg/tile.rs` models individual tiles with encoded bytes and metadata.
  - `src/gpkg/transaction.rs` provides the nestable transaction used internally.
- `src/arrow/` provides the optional Arrow reader integration (`ArrowGpkgReader`) behind the `arrow` feature.
- `src/bin/read_gpkg.rs` reads and prints a sample GeoPackage.
- `src/bin/write_gpkg.rs` writes a sample GeoPackage.
- `src/test/test_generated.gpkg` is the sample GeoPackage used by CLI/test workflows.
- `benchmarks/` holds the speed benchmarks against GDAL and other implementations (separate packages, not part of the crate; see `benchmarks/README.md`).
- `docs/rtree.md` explains the R-tree spatial index and the bulk build of `src/rtree.rs`; its figures are in `docs/img/`.

## Build, Test, and Development Commands
- `cargo build`: compile the library and binaries.
- `cargo check`: type-check quickly without producing artifacts.
- `cargo test`: run unit tests (currently minimal; add as features grow).
- `wasm-pack test --node -- --lib`: run the tests of `src/vfs.rs`, which is compiled only for `wasm32-unknown-unknown`. They use `#[wasm_bindgen_test]` instead of `#[test]`.
- `cargo run --bin read_gpkg`: run the sample reader against `src/test/test_generated.gpkg`.

## Coding Style & Naming Conventions
- Rust 2024 edition is used (see `Cargo.toml`).
- Follow standard Rust style: 4-space indentation, `snake_case` for functions/modules, `UpperCamelCase` for types.
- Prefer small, focused modules and keep SQL constants grouped in `src/ogc_sql.rs`.
- Use `rustfmt` defaults for formatting (`cargo fmt`) when modifying Rust files.

## Testing Guidelines
- Use `cargo test` for unit tests; place tests in `src/lib.rs` under `#[cfg(test)]` or in `tests/` if integration tests are added later.
- Name tests descriptively (e.g., `reads_points_table`).
- If you add new behavior, include a regression test or update the sample data workflow.

## Commit & Pull Request Guidelines
- Git history is minimal and does not establish a strict convention. Use concise, imperative messages (e.g., "Add gpkg schema helpers").
- PRs should describe the change, include the rationale, and list any new commands or test steps.
- If you update sample data, call it out explicitly and note any required regeneration steps.

## Configuration & Data Notes
- The crate uses `rusqlite` with the `bundled` feature; keep this in mind for build times and binary size.
- Avoid editing `src/test/test.gpkg` unless the change is intentional and documented in the PR.
