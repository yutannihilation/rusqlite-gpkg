//! Maintenance of the row of a feature layer in `gpkg_contents`: the extent and
//! `last_change`.
//!
//! The extent is what other tools zoom to without scanning the layer. Writes
//! only grow it, because shrinking it needs the geometries of all the features.
//! It is made exact when they are read anyway, i.e. when the spatial index is
//! rebuilt.
//!
//! A layer that is not registered in `gpkg_contents` has no row to maintain,
//! which is not an error.

use crate::bounds::Bounds;
use crate::error::{GpkgError, Result};
use crate::ogc_sql::{SQL_RECORD_CHANGE, SQL_UPDATE_GPKG_CONTENTS_EXTENT};
use crate::rtree::geometry_extent;
use rusqlite::{Connection, OptionalExtension};

/// Set `last_change` to now, and grow the extent so that it includes `bounds`,
/// the bounds of the geometries that were just written (`None` if there are
/// none).
///
/// If no extent is recorded, the layer is either new or written by something
/// that didn't record it. The bounds alone would be wrong for the latter, so
/// this reads the geometries of all the features. This happens only once per
/// layer, because the extent is recorded after that.
///
/// Run this in the same transaction as the write.
pub(crate) fn record_change(
    conn: &Connection,
    layer_name: &str,
    geometry_column: &str,
    primary_key_column: &str,
    bounds: Option<Bounds>,
) -> Result<()> {
    // NaN is bound as NULL, which leaves the side as it is.
    let [min_x, min_y, max_x, max_y] = bounds.map_or([f64::NAN; 4], Bounds::to_extent);
    let has_extent: Option<bool> = conn
        .prepare_cached(SQL_RECORD_CHANGE)?
        .query_row(
            rusqlite::params![layer_name, min_x, min_y, max_x, max_y],
            |row| row.get(0),
        )
        .optional()?;

    if has_extent == Some(false) && bounds.is_some_and(|b| b.is_valid()) {
        let extent = match geometry_extent(conn, layer_name, geometry_column, primary_key_column) {
            Ok(extent) => extent,
            Err(err @ GpkgError::Sql(rusqlite::Error::SqliteFailure(..))) => return Err(err),
            // Another feature has a geometry that this crate can't read. This
            // is no reason to refuse the write; the extent remains unknown.
            Err(_) => None,
        };
        set_extent(conn, layer_name, extent)?;
    }
    Ok(())
}

/// Replace the extent. `None` means that it is unknown, or that the layer has no
/// geometry. This doesn't change `last_change`.
pub(crate) fn set_extent(
    conn: &Connection,
    layer_name: &str,
    extent: Option<Bounds>,
) -> Result<()> {
    let [min_x, min_y, max_x, max_y] = extent.map_or([f64::NAN; 4], Bounds::to_extent);
    conn.execute(
        SQL_UPDATE_GPKG_CONTENTS_EXTENT,
        rusqlite::params![layer_name, min_x, min_y, max_x, max_y],
    )?;
    Ok(())
}
