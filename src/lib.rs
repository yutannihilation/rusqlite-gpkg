//! GeoPackage reader/writer built on top of rusqlite.
//!
//! ## Overview
//!
//! The crate supports three GeoPackage content types:
//!
//! **Feature layers** (spatial data with geometry):
//! - [`Gpkg`] -- the GeoPackage connection.
//! - [`GpkgLayer`] -- a single feature layer (table with geometry column).
//! - [`GpkgFeature`] -- a single feature (row with geometry + properties).
//! - [`GpkgFeatureRef`] -- a feature that borrows from the current row, for reading without allocation.
//!
//! **Attribute tables** (non-spatial tabular data, no geometry):
//! - [`GpkgAttributeTable`] -- a single attribute table.
//! - [`GpkgAttributeRow`] -- a single row (properties only, no geometry).
//!
//! **Tile pyramids** (raster data as image tiles):
//! - [`GpkgTilePyramid`] -- a single tile pyramid (table of PNG, JPEG, or WebP tiles).
//! - [`GpkgTile`] -- a single tile (encoded image bytes with format and dimension helpers).
//! - [`TileMatrixSet`] and [`TileMatrix`] -- its extent and zoom levels.
//!
//! [`Value`] represents a single property value in feature layers and attribute tables.
//!
//! Apache Arrow support is available behind the `arrow` feature flag, and
//! image decoding/encoding for tile pyramids is available behind the `image`
//! feature flag.
//!
//! `Gpkg` is the entry point and supports several open modes:
//! `Gpkg::open_read_only(path)`, `Gpkg::open(path)`, and `Gpkg::open_in_memory()`.
//!
//! `GpkgLayer::features()` loads all features into memory. For large datasets,
//! use `features_batch(batch_size)` to stream in chunks, or `for_each_feature()`
//! to visit the features one at a time without allocating for each of them.
//! `features_in_bbox(bbox)` returns only the features whose bounding box
//! intersects a box, which it finds through the R-tree spatial index.
//! `select_columns(names)` limits all of these to the property columns that are
//! needed, which is faster for a layer with many columns or long values.
//! `feature_count()` and `extent()` return the number of features and the
//! bounding box of all of them.
//!
//! `GpkgLayer::insert` and `GpkgLayer::update` accept any geometry that implements
//! `geo_traits::GeometryTrait<T = f64>` (for example `geo_types::Point`), or an
//! `Option` of it. `None` is written as a NULL geometry.
//!
//! ## Damaged files
//!
//! Like SQLite itself, this crate does not verify a file when reading it, so a
//! damaged file can give wrong, repeated, or missing rows without an error.
//! Before reading a file that you don't trust, check it with SQLite's
//! [`PRAGMA integrity_check`](https://www.sqlite.org/pragma.html#pragma_integrity_check),
//! e.g. through `rusqlite` or the `sqlite3` command. It reads the whole file, so it
//! can take long for a large one.
//!
//! ## Browser usage
//!
//! On `wasm32-unknown-unknown`, you can open with a custom writer (for example an OPFS-backed
//! writer wrapper) via `open_with_writer()`. The writer has to implement `Write`, `Seek`, and
//! `SetLen`:
//!
//! ```no_run
//! # #[cfg(all(target_family = "wasm", target_os = "unknown"))]
//! use rusqlite_gpkg::Gpkg;
//! # #[cfg(all(target_family = "wasm", target_os = "unknown"))]
//! # fn open_from_opfs<W: rusqlite_gpkg::SetLen + 'static>(opfs_writer: W) -> Result<(), rusqlite_gpkg::GpkgError> {
//! let _gpkg = Gpkg::open_with_writer("demo.sqlite", opfs_writer)?;
//! # Ok(())
//! # }
//! ```
//!
//! Note that this also keeps a full copy of the database in memory, so the memory use grows
//! with the size of the database.
//!
//! If you prefer a storage-agnostic flow, use `to_bytes()` / `from_bytes()`:
//!
//! ```no_run
//! use rusqlite_gpkg::Gpkg;
//! let gpkg = Gpkg::open_in_memory()?;
//! let bytes = gpkg.to_bytes()?;
//! let _restored = Gpkg::from_bytes(&bytes)?;
//! # Ok::<(), rusqlite_gpkg::GpkgError>(())
//! ```
//!
//! ## Gpkg
//!
//! `Gpkg` represents the GeoPackage connection and is the entry point for
//! opening databases, listing layers, and creating new layers.
//!
//! - `list_layers()` / `get_layer(name)` / `create_layer(...)` for feature layers.
//! - `list_attribute_tables()` / `get_attribute_table(name)` / `create_attribute_table(...)` for attribute tables.
//! - `list_tile_pyramids()` / `get_tile_pyramid(name)` / `create_tile_pyramid(...)` for tile pyramids.
//!
//! ```no_run
//! use rusqlite_gpkg::Gpkg;
//! let gpkg = Gpkg::open_read_only("data/example.gpkg")?;
//! let layer = gpkg.get_layer("points")?;
//! # Ok::<(), rusqlite_gpkg::GpkgError>(())
//! ```
//!
//! ## GpkgLayer
//!
//! `GpkgLayer` models a single feature table. It exposes schema information
//! (geometry column, property columns) and provides read/write operations.
//!
//! ```no_run
//! use geo_types::Point;
//! use rusqlite_gpkg::{Gpkg, params};
//! let layer = Gpkg::open("data.gpkg")?.get_layer("points")?;
//! layer.insert(Point::new(1.0, 2.0), params!["alpha", 7_i64])?;
//! # Ok::<(), rusqlite_gpkg::GpkgError>(())
//! ```
//!
//! To write many features to one layer, wrap the writes in
//! `GpkgLayer::bulk_write`. The writes become one transaction, and the R-tree
//! spatial index is rebuilt once at the end instead of being updated on every
//! write.
//!
//! ```no_run
//! use geo_types::Point;
//! use rusqlite_gpkg::{Gpkg, params};
//! let layer = Gpkg::open("data.gpkg")?.get_layer("points")?;
//! layer.bulk_write(|| {
//!     for i in 0..100_000_i64 {
//!         layer.insert(Point::new(i as f64, 0.0), params!["alpha", i])?;
//!     }
//!     Ok(())
//! })?;
//! # Ok::<(), rusqlite_gpkg::GpkgError>(())
//! ```
//!
//! ## GpkgFeature
//!
//! `GpkgFeature` represents one row. You can read the primary key, geometry, and
//! property values from it.
//!
//! ```no_run
//! use rusqlite_gpkg::Gpkg;
//! let features = Gpkg::open_read_only("data.gpkg")?
//!     .get_layer("points")?
//!     .features()?;
//! let feature = features.first().expect("feature");
//! let _geom = feature.geometry()?;
//! # Ok::<(), rusqlite_gpkg::GpkgError>(())
//! ```
//!
//! ## Value
//!
//! `Value` is the crate's owned dynamic value for feature properties, mirroring
//! SQLite's dynamic typing. Convert with `try_into()` or match directly.
//!
//! ```no_run
//! use rusqlite_gpkg::Gpkg;
//! let features = Gpkg::open_read_only("data.gpkg")?
//!     .get_layer("points")?
//!     .features()?;
//! let feature = features.first().expect("feature");
//! let name: String = feature
//!     .property("name")
//!     .ok_or_else(|| rusqlite_gpkg::GpkgError::MissingProperty {
//!         property: "name".to_string(),
//!     })?
//!     .try_into()?;
//! # Ok::<(), rusqlite_gpkg::GpkgError>(())
//! ```
//!
//! ## Attribute tables
//!
//! Attribute tables hold non-spatial data (no geometry column). They follow
//! the GeoPackage spec Section 2.4 (`data_type = 'attributes'` in `gpkg_contents`).
//!
//! ```no_run
//! use rusqlite_gpkg::{ColumnSpec, ColumnType, Gpkg, params};
//! let gpkg = Gpkg::open_in_memory()?;
//! let columns = vec![
//!     ColumnSpec { name: "name".to_string(), column_type: ColumnType::Varchar },
//!     ColumnSpec { name: "value".to_string(), column_type: ColumnType::Integer },
//! ];
//! let table = gpkg.create_attribute_table("observations", &columns)?;
//! table.insert(params!["alpha", 7_i64])?;
//!
//! let rows = table.rows()?;
//! let name: String = rows[0].property("name").unwrap().try_into()?;
//! # Ok::<(), rusqlite_gpkg::GpkgError>(())
//! ```
//!
//! ## Tile pyramids
//!
//! Tile pyramids hold raster data as image tiles at one or more zoom levels.
//! They follow the GeoPackage spec Section 2.2 (`data_type = 'tiles'` in
//! `gpkg_contents`).
//!
//! Tiles are stored and returned as encoded images (PNG, JPEG, or WebP). With
//! the `image` feature enabled, `GpkgTilePyramid::put_image()`,
//! `GpkgTilePyramid::decode_tile()`, and `GpkgTile::decode()` encode and decode
//! `image::DynamicImage` values directly. The Tiled Gridded Coverage Data
//! extension (elevation and other measured values) is not supported yet.
//!
//! A [`TileMatrixSet`] defines the spatial reference system, the bounding box,
//! and the zoom levels. A tile is addressed by
//! `(zoom_level, tile_column, tile_row)`, counted from the upper-left corner.
//! Any tile may be absent. [`TileMatrixSet::for_raster`] and
//! [`TileMatrixSet::web_mercator`] build the common layouts.
//!
//! ```no_run
//! use rusqlite_gpkg::{Gpkg, TileMatrixSet};
//! let gpkg = Gpkg::open_in_memory()?;
//!
//! // A 512 x 512 pixel image in EPSG:4326, split into four 256 x 256 tiles.
//! let extent = [139.0, 35.0, 140.0, 36.0];
//! let tile_matrix_set = TileMatrixSet::for_raster(4326, extent, (512, 512), 256)?;
//! let pyramid = gpkg.create_tile_pyramid("imagery", &tile_matrix_set)?;
//! // Record the image's own extent: the bounding box can be larger.
//! pyramid.set_extent(extent)?;
//!
//! // The highest zoom level (1 here) has the image's own resolution.
//! // Zoom level 0 is a single tile, for an overview.
//! let png: Vec<u8> = std::fs::read("tile_0_0.png").expect("a 256 x 256 PNG image");
//! pyramid.put_tile(1, 0, 0, &png)?;
//!
//! let tile = pyramid.tile(1, 0, 0)?.expect("tile exists");
//! assert_eq!(tile.data(), png.as_slice());
//! assert_eq!(pyramid.tile(1, 1, 1)?, None);
//! assert_eq!(pyramid.tile_bounds(1, 0, 0), Some([139.0, 35.5, 139.5, 36.0]));
//! # Ok::<(), rusqlite_gpkg::GpkgError>(())
//! ```
//!
//! ## Arrow (feature = "arrow")
//!
//! The Arrow reader yields `RecordBatch`es for a layer. It borrows the `Gpkg`
//! because it holds a prepared statement internally.
//!
//! ```no_run
//! # #[cfg(feature = "arrow")]
//! use rusqlite_gpkg::{ArrowGpkgReader, Gpkg};
//! # #[cfg(feature = "arrow")]
//! fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     let gpkg = Gpkg::open_read_only("data/example.gpkg")?;
//!     let mut reader = ArrowGpkgReader::new(&gpkg, "points", 256)?;
//!     let _batch = reader.next().transpose()?;
//!     Ok(())
//! }
//! # #[cfg(not(feature = "arrow"))]
//! fn main() {}
//! ```
#![cfg_attr(docsrs, feature(doc_cfg))]

mod bounds;
mod error;
mod gpkg;
mod sql_functions;

#[cfg(feature = "arrow")]
mod arrow;

mod conversions;
mod ogc_sql;
mod rtree;
mod types;
#[cfg(all(target_family = "wasm", target_os = "unknown"))]
#[cfg_attr(docsrs, doc(cfg(all(target_family = "wasm", target_os = "unknown"))))]
pub mod vfs;

#[cfg(feature = "arrow")]
pub use arrow::attribute_reader::ArrowGpkgAttributeReader;
#[cfg(feature = "arrow")]
pub use arrow::attribute_writer::ArrowGpkgAttributeWriter;
#[cfg(feature = "arrow")]
pub use arrow::reader::ArrowGpkgReader;
#[cfg(feature = "arrow")]
pub use arrow::writer::ArrowGpkgWriter;

pub use error::{GpkgError, Result};
pub use gpkg::{
    Gpkg, GpkgAttributeRow, GpkgAttributeTable, GpkgFeature, GpkgFeatureBatchIterator,
    GpkgFeatureRef, GpkgLayer, GpkgLayerReader, GpkgTile, GpkgTilePyramid, MaybeGeometry, ValueRef,
};
pub use sql_functions::register_spatial_functions;
pub use types::{
    AxisRequirement, ColumnSpec, ColumnType, DimensionSpec, GeometryTypeSpec, GpkgLayerMetadata,
    TileFormat, TileMatrix, TileMatrixSet, Value,
};

// Re-export types used in public fields to keep the public API stable.
pub use wkb::reader::{Dimension, GeometryType};

#[cfg(all(target_family = "wasm", target_os = "unknown"))]
#[cfg_attr(docsrs, doc(cfg(all(target_family = "wasm", target_os = "unknown"))))]
pub use vfs::{HybridVfsBuilder, HybridVfsHandle, SetLen};
