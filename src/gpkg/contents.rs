//! Maintenance of the row of a feature layer in `gpkg_contents`: the extent and
//! `last_change`.
//!
//! The extent is what other tools zoom to without scanning the layer. Writes
//! only grow it, because shrinking it needs the geometries of all the features.
//! It is made exact when they are read anyway, i.e. when the spatial index is
//! rebuilt.
//!
//! Updating the row costs more than writing a feature, so `bulk_write()` puts it
//! off with [`DeferredChanges`].
//!
//! A layer that is not registered in `gpkg_contents` has no row to maintain,
//! which is not an error.

use crate::bounds::Bounds;
use crate::error::{GpkgError, Result};
use crate::ogc_sql::{SQL_RECORD_CHANGE, SQL_UPDATE_GPKG_CONTENTS_EXTENT};
use crate::rtree::geometry_extent;
use rusqlite::{Connection, OptionalExtension};
use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;

/// The layers whose changes are recorded later, at the end of `bulk_write()`,
/// and the bounds of the geometries that were written to them so far.
///
/// This is shared by everything that writes through the same connection, so
/// that it doesn't matter which handle of the layer is used.
#[derive(Clone, Debug, Default)]
pub(super) struct DeferredChanges(Rc<RefCell<HashMap<String, Option<Bounds>>>>);

impl DeferredChanges {
    /// Put off the changes of a layer until the returned value is dropped.
    /// Returns `None` if they are already put off.
    pub(super) fn defer(&self, layer_name: &str) -> Option<Deferral> {
        let mut layers = self.0.borrow_mut();
        if layers.contains_key(layer_name) {
            return None;
        }
        layers.insert(layer_name.to_string(), None);
        Some(Deferral {
            changes: self.clone(),
            layer_name: layer_name.to_string(),
        })
    }

    pub(super) fn is_deferred(&self, layer_name: &str) -> bool {
        self.0.borrow().contains_key(layer_name)
    }

    /// Add a change if the changes of the layer are put off. Returns whether
    /// they are.
    pub(super) fn add(&self, layer_name: &str, bounds: Option<Bounds>) -> bool {
        let mut layers = self.0.borrow_mut();
        let Some(all_bounds) = layers.get_mut(layer_name) else {
            return false;
        };
        if let Some(bounds) = bounds {
            Bounds::extend(all_bounds, bounds);
        }
        true
    }
}

/// See [`DeferredChanges::defer()`].
pub(super) struct Deferral {
    changes: DeferredChanges,
    layer_name: String,
}

impl Deferral {
    /// Stop putting the changes off, and return the bounds of what was written.
    /// They can be too large, because they include what was rolled back.
    pub(super) fn finish(self) -> Option<Bounds> {
        self.changes.0.borrow_mut().remove(&self.layer_name)?
    }
}

impl Drop for Deferral {
    fn drop(&mut self) {
        self.changes.0.borrow_mut().remove(&self.layer_name);
    }
}

/// Set `last_change` to now, and grow the extent so that it includes `bounds`,
/// the bounds of the geometries that were just written (`None` if there are
/// none).
///
/// If no extent is recorded, the layer is either new or written by something
/// that didn't record it. The bounds alone would be wrong for the latter, so
/// this reads the geometries of all the features. This happens only once per
/// layer, because the extent is recorded after that (unless one of the
/// geometries can't be read).
///
/// Run this in the same transaction as the write.
pub(super) fn record_change(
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
pub(super) fn set_extent(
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
