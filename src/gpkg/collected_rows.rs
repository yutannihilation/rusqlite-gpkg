//! The entries of the spatial index, collected while `bulk_write()` inserts the
//! rows, so that the index can be built without reading the table again.
//!
//! An entry that is missing, or one too many, would make an index that silently
//! returns wrong results. So the entries are used only if they are known to be
//! complete, which is checked at the end instead of watching for everything that
//! can happen until then:
//!
//! - The table was empty at the beginning.
//! - SQLite has counted as many changed rows on the connection as were recorded
//!   here. So, nothing else has inserted, updated, or deleted a row, in whatever
//!   way: another method of the layer, SQL, a trigger, or a foreign key.
//! - The schema is the same. So, the table is still the same one.
//! - The table has as many rows as were recorded here. All of its rows are among
//!   them, because nothing else has inserted any, so none of them is gone.
//!   SQLite doesn't count the rows that a rollback to a savepoint or
//!   `ON CONFLICT REPLACE` removes as changes.
//!
//! This also gives up in some cases where the entries are complete, e.g. if
//! another table was written to.

use super::GpkgLayer;
use crate::bounds::Bounds;
use crate::error::Result;
use crate::ogc_sql::{SQL_SCHEMA_VERSION, sql_count_rows, sql_is_empty_rowid_table};
use crate::rtree::Cell;
use rusqlite::Connection;

/// Rows that were inserted into a layer.
#[derive(Debug, Default)]
pub(crate) struct InsertedRows {
    /// The number of the rows. Count only what SQLite reports as changed.
    count: u64,
    /// The entries of the rows whose geometry is neither NULL nor empty.
    entries: Vec<Cell>,
    /// The number of rows of other tables that were changed along with them.
    other_changes: u64,
}

impl InsertedRows {
    pub(crate) fn add(&mut self, rowid: i64, bounds: Option<Bounds>) {
        self.count += 1;
        if let Some(b) = bounds {
            let entry = Cell::new(rowid, b.minx, b.maxx, b.miny, b.maxy);
            self.entries.push(entry);
        }
    }

    #[cfg(feature = "arrow")]
    pub(crate) fn add_other_changes(&mut self, count: usize) {
        self.other_changes += count as u64;
    }
}

/// All the rows that were inserted into a layer since `bulk_write()` began.
#[derive(Debug)]
pub(super) struct CollectedRows {
    geometry_column: String,
    primary_key: String,
    total_changes: u64,
    schema_version: i64,
    rows: InsertedRows,
}

impl CollectedRows {
    /// Begin to collect the rows. Returns `None` if they can't be all the rows of
    /// the layer in the end. Run this in the transaction of `bulk_write()`, after
    /// the triggers are dropped.
    pub(super) fn begin(conn: &Connection, layer: &GpkgLayer) -> Result<Option<Self>> {
        // Ask the database for the primary key, because the table can have been
        // changed since the layer was opened. The ID that `insert()` returns must
        // be what a read of the table would give.
        let can_be_complete: bool = conn.query_row(
            &sql_is_empty_rowid_table(&layer.layer_name),
            [&layer.layer_name, &layer.primary_key.name],
            |row| row.get(0),
        )?;
        if !can_be_complete {
            return Ok(None);
        }
        Ok(Some(Self {
            geometry_column: layer.geometry_column.clone(),
            primary_key: layer.primary_key.name.clone(),
            total_changes: conn.total_changes(),
            schema_version: schema_version(conn)?,
            rows: InsertedRows::default(),
        }))
    }

    /// Whether the rows that a handle of the layer inserts can be collected. A
    /// handle that was opened before the table was changed can be for another
    /// geometry column, or return the value of another column as the ID.
    pub(super) fn is_for(&self, layer: &GpkgLayer) -> bool {
        self.geometry_column == layer.geometry_column && self.primary_key == layer.primary_key.name
    }

    pub(super) fn add(&mut self, rowid: i64, bounds: Option<Bounds>) {
        self.rows.add(rowid, bounds);
    }

    #[cfg(feature = "arrow")]
    pub(super) fn append(&mut self, mut rows: InsertedRows) {
        self.rows.count += rows.count;
        self.rows.other_changes += rows.other_changes;
        self.rows.entries.append(&mut rows.entries);
    }

    /// The entries of the spatial index, or `None` if they may not be those of
    /// all the rows of the layer (see the documentation of the module).
    pub(super) fn into_complete_entries(
        self,
        conn: &Connection,
        layer: &GpkgLayer,
    ) -> Result<Option<Vec<Cell>>> {
        let recorded_changes = self.rows.count + self.rows.other_changes;
        if conn.total_changes() - self.total_changes != recorded_changes
            || schema_version(conn)? != self.schema_version
        {
            return Ok(None);
        }
        // This doesn't read the rows, only the pages that they are on.
        let count: i64 =
            conn.query_row(&sql_count_rows(&layer.layer_name), [], |row| row.get(0))?;
        Ok((count as u64 == self.rows.count).then_some(self.rows.entries))
    }
}

fn schema_version(conn: &Connection) -> Result<i64> {
    Ok(conn.query_row(SQL_SCHEMA_VERSION, [], |row| row.get(0))?)
}
