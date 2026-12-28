//! GeoPackage reader/writer surface backed by rusqlite.
//!
//! This module provides three content types:
//!
//! - **Feature layers** ([`GpkgLayer`] / [`GpkgFeature`]): tables with a geometry column and spatial index.
//! - **Attribute tables** ([`GpkgAttributeTable`] / [`GpkgAttributeRow`]): non-spatial tables with no geometry column.
//! - **Tile pyramids** ([`GpkgTilePyramid`] / [`GpkgTile`]): tables of image tiles at one or more zoom levels.
//!
//! [`Gpkg`] is the connection entry point for all of them.

mod attribute_row;
mod attribute_table;
mod batch_iterator;
mod feature;
mod feature_ref;
#[allow(clippy::module_inception)]
mod gpkg;
mod layer;
mod layer_reader;
mod maybe_geometry;
mod paged_query;
mod tile;
mod tile_pyramid;
mod transaction;

pub use attribute_row::GpkgAttributeRow;
pub use attribute_table::GpkgAttributeTable;
pub use batch_iterator::GpkgFeatureBatchIterator;
pub use feature::GpkgFeature;
pub use feature_ref::{GpkgFeatureRef, ValueRef};
pub use gpkg::Gpkg;
pub use layer::GpkgLayer;
pub use layer_reader::GpkgLayerReader;
pub use maybe_geometry::MaybeGeometry;
pub use tile::GpkgTile;
pub use tile_pyramid::GpkgTilePyramid;

#[cfg(all(test, feature = "arrow"))]
pub(crate) use feature::tests::{coords, raw_wkb};
pub(crate) use feature::{
    blob_to_wkb, geometry_to_gpkg_geometry, gpkg_geometry_bounds, gpkg_geometry_to_wkb,
};
#[cfg(feature = "arrow")]
pub(crate) use feature::{
    contains_ewkb, ensure_supported_wkb, gpkg_geometry_to_wkb_bytes, parse_wkb,
    wkb_to_gpkg_geometry,
};
#[cfg(feature = "arrow")]
pub(crate) use feature_ref::read_value;
#[cfg(all(test, feature = "arrow"))]
pub(crate) use gpkg::tests::create_curve_layer;
#[cfg(feature = "arrow")]
pub(crate) use paged_query::PagedQuery;
