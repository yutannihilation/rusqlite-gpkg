//! Maintenance of the row of a feature layer in `gpkg_contents`: the extent and
//! `last_change`.
//!
//! The extent is what other tools zoom to without scanning the layer. Writes
//! only grow it, because shrinking it needs the geometries of all the features.
//! It is made exact when they are all known anyway, i.e. when the spatial index
//! is rebuilt. Infinite coordinates don't count, as nothing can zoom to them.
//!
//! Updating the row costs more than writing a feature, so `bulk_write()` puts it
//! off (see [`ContentsState::defer()`]).
//!
//! A layer that is not registered in `gpkg_contents` has no row to maintain,
//! which is not an error. Neither is a database without the table: a layer can
//! be opened without it.

use super::GpkgLayer;
use super::collected_rows::CollectedRows;
#[cfg(feature = "arrow")]
use super::collected_rows::InsertedRows;
use super::primary_key::KeptInsertStatement;
use super::transaction::Transaction;
use crate::bounds::Bounds;
use crate::error::{GpkgError, Result};
use crate::ogc_sql::{SQL_RECORD_CHANGE, SQL_UPDATE_GPKG_CONTENTS_EXTENT, is_view, table_exists};
use crate::rtree::{Cell, for_each_geometry_bounds};
use rusqlite::{Connection, OptionalExtension};
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::rc::Rc;

/// What is known about the layers besides what `gpkg_contents` has.
///
/// This is shared by everything that writes through the same connection, so
/// that it doesn't matter which handle of a layer is used.
#[derive(Clone, Debug, Default)]
pub(super) struct ContentsState(Rc<RefCell<State>>);

#[derive(Debug, Default)]
struct State {
    /// The layers whose changes are recorded later, at the end of
    /// `bulk_write()`.
    deferred: HashMap<String, Deferred>,
    /// The layers whose extent can't be computed, because they have a geometry
    /// that this crate can't read. This is to not try it again on every write.
    without_extent: HashSet<String>,
}

/// What `bulk_write()` keeps for a layer until it ends.
#[derive(Debug, Default)]
struct Deferred {
    /// The bounds of what was written so far.
    bounds: Option<Bounds>,
    /// The statement of the last `insert()`, for the next one.
    insert_statement: Option<KeptInsertStatement>,
    /// The rows that were inserted, to build the spatial index from. `None` if
    /// they are known not to be all the rows of the layer.
    collected_rows: Option<CollectedRows>,
}

impl Deferred {
    fn add_bounds(&mut self, bounds: Option<Bounds>) {
        if let Some(bounds) = bounds {
            Bounds::extend_finite(&mut self.bounds, bounds);
        }
    }

    fn collected_rows_for(&mut self, layer: &GpkgLayer) -> Option<&mut CollectedRows> {
        self.collected_rows
            .as_mut()
            .filter(|rows| rows.is_for(layer))
    }
}

impl ContentsState {
    /// Begin a transaction for writing to a layer.
    pub(super) fn begin<'a>(&self, conn: &'a Connection) -> Result<Transaction<'a>> {
        self.forget_stale_deferrals(conn);
        Transaction::begin(conn)
    }

    /// `bulk_write()` is one transaction. If none is active, SQLite has rolled
    /// it back by itself, and what is written from now on is committed without
    /// waiting for its end, so nothing can be put off anymore.
    fn forget_stale_deferrals(&self, conn: &Connection) {
        if conn.is_autocommit() {
            self.0.borrow_mut().deferred.clear();
        }
    }

    /// Put off the changes of a layer until the returned value is dropped.
    /// Returns `None` if they are already put off. Run this in a transaction
    /// that [`begin()`](Self::begin) returned.
    pub(super) fn defer(&self, layer_name: &str) -> Option<Deferral> {
        let deferred = &mut self.0.borrow_mut().deferred;
        if deferred.contains_key(layer_name) {
            return None;
        }
        deferred.insert(layer_name.to_string(), Deferred::default());
        Some(Deferral {
            state: self.clone(),
            layer_name: layer_name.to_string(),
        })
    }

    fn is_deferred(&self, conn: &Connection, layer_name: &str) -> bool {
        self.forget_stale_deferrals(conn);
        self.0.borrow().deferred.contains_key(layer_name)
    }

    /// Add a change if the changes of the layer are put off. Returns whether
    /// they are. The inserted rows are no longer collected after that; to go on,
    /// use [`end_insert()`](Self::end_insert) or `record_inserted_rows()`.
    fn add(&self, layer_name: &str, bounds: Option<Bounds>) -> bool {
        let deferred = &mut self.0.borrow_mut().deferred;
        let Some(deferred) = deferred.get_mut(layer_name) else {
            return false;
        };
        // This is only to free the memory early. That they are not complete would
        // be found in the end, too.
        deferred.collected_rows = None;
        deferred.add_bounds(bounds);
        true
    }

    /// Begin to insert a row if the changes of the layer are put off. Returns
    /// `None` if they are not. Otherwise, returns the insert statement that was
    /// kept, if any. It is taken out while it runs, so that nothing is borrowed
    /// then.
    fn begin_insert(
        &self,
        conn: &Connection,
        layer_name: &str,
    ) -> Option<Option<KeptInsertStatement>> {
        self.forget_stale_deferrals(conn);
        let deferred = &mut self.0.borrow_mut().deferred;
        Some(deferred.get_mut(layer_name)?.insert_statement.take())
    }

    /// Keep the insert statement for the next `insert()`, and add the row unless
    /// the insertion failed. The statement is dropped with the [`Deferral`] at the
    /// latest.
    fn end_insert(
        &self,
        layer: &GpkgLayer,
        statement: KeptInsertStatement,
        inserted: Option<(i64, Option<Bounds>)>,
    ) {
        let deferred = &mut self.0.borrow_mut().deferred;
        let Some(deferred) = deferred.get_mut(&layer.layer_name) else {
            return;
        };
        deferred.insert_statement = Some(statement);
        if let Some((id, bounds)) = inserted {
            deferred.add_bounds(bounds);
            if let Some(rows) = deferred.collected_rows_for(layer) {
                rows.add(id, bounds);
            }
        }
    }

    /// Forget that the extent of a layer can't be computed, because the layer
    /// has other features now.
    pub(super) fn retry_extent(&self, layer_name: &str) {
        self.0.borrow_mut().without_extent.remove(layer_name);
    }
}

/// See [`ContentsState::defer()`].
pub(super) struct Deferral {
    state: ContentsState,
    layer_name: String,
}

impl Deferral {
    /// Collect the rows that are inserted from now on.
    pub(super) fn collect_rows(&self, rows: Option<CollectedRows>) {
        let deferred = &mut self.state.0.borrow_mut().deferred;
        if let Some(deferred) = deferred.get_mut(&self.layer_name) {
            deferred.collected_rows = rows;
        }
    }

    /// Stop putting the changes off, and return what was written.
    pub(super) fn finish(self) -> DeferredChanges {
        let deferred = &mut self.state.0.borrow_mut().deferred;
        let deferred = deferred.remove(&self.layer_name).unwrap_or_default();
        DeferredChanges {
            bounds: deferred.bounds,
            collected_rows: deferred.collected_rows,
        }
    }
}

/// What was written to a layer while its changes were put off.
#[derive(Default)]
pub(super) struct DeferredChanges {
    /// The bounds of what was written. They can be too large, because they
    /// include what was rolled back.
    pub(super) bounds: Option<Bounds>,
    collected_rows: Option<CollectedRows>,
}

impl DeferredChanges {
    /// The entries of the spatial index and the extent of the layer, or `None` if
    /// the table has to be read for them.
    pub(super) fn into_complete_entries(
        self,
        conn: &Connection,
        layer: &GpkgLayer,
    ) -> Result<Option<(Vec<Cell>, Option<Bounds>)>> {
        let Some(rows) = self.collected_rows else {
            return Ok(None);
        };
        let entries = rows.into_complete_entries(conn, layer)?;
        // Nothing else was written, so the bounds are exact as well.
        Ok(entries.map(|entries| (entries, self.bounds.filter(Bounds::is_valid))))
    }
}

impl Drop for Deferral {
    fn drop(&mut self) {
        let deferred = &mut self.state.0.borrow_mut().deferred;
        deferred.remove(&self.layer_name);
    }
}

impl GpkgLayer {
    /// Run a statement that writes to the layer and, if it changed any row,
    /// record the change (see [`record_change()`](Self::record_change)).
    /// Returns the number of changed rows.
    pub(super) fn execute_and_record(
        &self,
        sql: &str,
        params: impl rusqlite::Params,
        bounds: Option<Bounds>,
    ) -> Result<usize> {
        let tx = self.begin_unless_deferred()?;
        let changed = self.conn.prepare_cached(sql)?.execute(params)?;
        // An update of a feature that doesn't exist changes nothing.
        if changed > 0 {
            self.record_change(bounds)?;
        }
        tx.map_or(Ok(()), Transaction::commit)?;
        Ok(changed)
    }

    /// Insert a feature, and record the change as `execute_and_record()` does.
    /// Returns the ID of the feature.
    pub(super) fn insert_and_record(
        &self,
        params: impl rusqlite::Params,
        bounds: Option<Bounds>,
    ) -> Result<i64> {
        let Some(kept) = self
            .contents_state
            .begin_insert(&self.conn, &self.layer_name)
        else {
            let tx = Transaction::begin(&self.conn)?;
            let id = self.insert_statement.run(&self.conn, params)?;
            self.record_change(bounds)?;
            tx.commit()?;
            return Ok(id);
        };

        let mut statement = match kept {
            Some(kept) if kept.is_for(&self.insert_statement) => kept,
            _ => self.insert_statement.keep(&self.conn)?,
        };
        let result = self.insert_statement.run_kept(&mut statement, params);
        let inserted = result.as_ref().ok().map(|&id| (id, bounds));
        self.contents_state.end_insert(self, statement, inserted);
        result
    }

    /// Whether [`record_inserted_rows()`](Self::record_inserted_rows) uses the
    /// rows, i.e. whether they need to be collected.
    #[cfg(feature = "arrow")]
    pub(crate) fn collects_inserted_rows(&self) -> bool {
        let deferred = &mut self.contents_state.0.borrow_mut().deferred;
        deferred
            .get_mut(&self.layer_name)
            .is_some_and(|deferred| deferred.collected_rows_for(self).is_some())
    }

    /// The same as [`record_change()`](Self::record_change), for a change that
    /// was only the insertion of `rows` (`None` if they were not collected).
    #[cfg(feature = "arrow")]
    pub(crate) fn record_inserted_rows(
        &self,
        rows: Option<InsertedRows>,
        bounds: Option<Bounds>,
    ) -> Result<()> {
        if let Some(rows) = rows {
            let deferred = &mut self.contents_state.0.borrow_mut().deferred;
            if let Some(deferred) = deferred.get_mut(&self.layer_name)
                && let Some(collected_rows) = deferred.collected_rows_for(self)
            {
                collected_rows.append(rows);
                deferred.add_bounds(bounds);
                return Ok(());
            }
        }
        self.record_change(bounds)
    }

    /// Begin the transaction of a write and the update of `gpkg_contents`.
    /// None is needed if the latter is put off, because the write is then a
    /// single statement.
    fn begin_unless_deferred(&self) -> Result<Option<Transaction<'_>>> {
        (!self
            .contents_state
            .is_deferred(&self.conn, &self.layer_name))
        .then(|| Transaction::begin(&self.conn))
        .transpose()
    }

    /// Set `last_change` to now, and grow the extent so that it includes
    /// `bounds`, the bounds of the geometries that were just written (`None` if
    /// there are none). While `bulk_write()` is running, this is put off.
    ///
    /// If no extent is recorded, the layer is either new or written by something
    /// that didn't record it. The bounds alone would be wrong for the latter, so
    /// this reads the geometries of all the features. This happens only once per
    /// layer, because the extent is recorded after that, or known to be
    /// impossible to compute.
    ///
    /// Run this in the same transaction as the write.
    pub(crate) fn record_change(&self, bounds: Option<Bounds>) -> Result<()> {
        if self.contents_state.add(&self.layer_name, bounds) {
            return Ok(());
        }

        let bounds = bounds.map(Bounds::finite_sides);
        // NaN is bound as NULL, which leaves the side as it is.
        let [min_x, min_y, max_x, max_y] = bounds.map_or([f64::NAN; 4], Bounds::to_extent);
        let has_extent: rusqlite::Result<Option<bool>> = self
            .conn
            .prepare_cached(SQL_RECORD_CHANGE)
            .and_then(|mut stmt| {
                stmt.query_row(
                    rusqlite::params![self.layer_name, min_x, min_y, max_x, max_y],
                    |row| row.get(0),
                )
                .optional()
            });
        let has_extent = self.unless_no_contents(has_extent)?.flatten();

        if has_extent == Some(false)
            && bounds.is_some_and(|b| b.is_valid())
            && !self.is_without_extent()
        {
            match self.compute_finite_extent() {
                Ok(extent) => self.set_recorded_extent(extent)?,
                Err(err @ GpkgError::Sql(rusqlite::Error::SqliteFailure(..))) => return Err(err),
                // Another feature has a geometry that this crate can't read.
                // This is no reason to refuse the write.
                Err(_) => {
                    let without_extent = &mut self.contents_state.0.borrow_mut().without_extent;
                    without_extent.insert(self.layer_name.clone());
                }
            }
        }
        Ok(())
    }

    /// Replace the extent in `gpkg_contents`. `None` means that the layer has no
    /// geometry. This doesn't change `last_change`.
    pub(super) fn set_recorded_extent(&self, extent: Option<Bounds>) -> Result<()> {
        self.contents_state.retry_extent(&self.layer_name);
        let [min_x, min_y, max_x, max_y] = extent.map_or([f64::NAN; 4], Bounds::to_extent);
        let updated = self.conn.execute(
            SQL_UPDATE_GPKG_CONTENTS_EXTENT,
            rusqlite::params![self.layer_name, min_x, min_y, max_x, max_y],
        );
        self.unless_no_contents(updated)?;
        Ok(())
    }

    fn is_without_extent(&self) -> bool {
        let without_extent = &self.contents_state.0.borrow().without_extent;
        without_extent.contains(&self.layer_name)
    }

    /// Like [`extent()`](Self::extent), but without the infinite coordinates.
    fn compute_finite_extent(&self) -> Result<Option<Bounds>> {
        let mut extent = None;
        for_each_geometry_bounds(
            &self.conn,
            &self.layer_name,
            &self.geometry_column,
            &self.primary_key.name,
            |_, bounds| {
                Bounds::extend_finite(&mut extent, bounds);
                Ok(())
            },
        )?;
        Ok(extent.filter(Bounds::is_valid))
    }

    /// Turn the error of an update of `gpkg_contents` into `None` if there is no
    /// such table to update.
    fn unless_no_contents<T>(&self, result: rusqlite::Result<T>) -> Result<Option<T>> {
        const TABLE: &str = "gpkg_contents";
        match result {
            Ok(value) => Ok(Some(value)),
            Err(_) if !table_exists(&self.conn, TABLE)? || is_view(&self.conn, TABLE)? => Ok(None),
            Err(err) => Err(err.into()),
        }
    }
}
