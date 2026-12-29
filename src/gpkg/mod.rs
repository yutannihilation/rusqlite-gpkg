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
mod collected_rows;
mod contents;
mod feature;
mod feature_ref;
#[allow(clippy::module_inception)]
mod gpkg;
mod layer;
mod layer_reader;
mod maybe_geometry;
mod paged_query;
mod primary_key;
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
pub(crate) use batch_iterator::tests::create_points;
#[cfg(feature = "arrow")]
pub(crate) use collected_rows::InsertedRows;
#[cfg(all(test, feature = "arrow"))]
pub(crate) use feature::tests::raw_wkb;
#[cfg(feature = "arrow")]
pub(crate) use feature::{
    EWKB_FLAGS, gpkg_geometry_to_wkb_bytes, wkb_to_gpkg_geometry, wkb_type_code,
};
pub(crate) use feature::{
    EncodedGeometry, geometry_to_gpkg_geometry, gpkg_geometry_bounds, gpkg_geometry_to_wkb,
    parse_wkb,
};
#[cfg(feature = "arrow")]
pub(crate) use feature_ref::read_value;
#[cfg(test)]
pub(crate) use paged_query::tests::{assert_corrupt, corrupt_to_loop};
#[cfg(feature = "arrow")]
pub(crate) use paged_query::{PageKey, PagedQuery};
