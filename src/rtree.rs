//! Maintenance of the R-tree spatial index in bulk.
//!
//! The spatial index of a GeoPackage layer is an SQLite R\*Tree virtual table
//! (`rtree_<table>_<column>`) that triggers on the feature table keep in sync,
//! so every change of a row updates the R-tree. For many changes, it is cheaper
//! to drop the triggers for the time being and to fill the R-tree again from
//! the feature table when the changes are done.
//!
//! Everything here must run in a transaction.

use crate::error::Result;
use crate::ogc_sql::{
    SQL_RTREE_TRIGGER_EXISTS, SQL_SELECT_RTREE_TRIGGERS, gpkg_rtree_create_sql,
    gpkg_rtree_drop_sql, gpkg_rtree_load_sql, rtree_name, sql_drop_trigger,
};
use rusqlite::Connection;

/// Rebuild the R-tree of a geometry column from the rows of the feature table.
pub(crate) fn rebuild_rtree(
    conn: &Connection,
    table: &str,
    geom_column: &str,
    id_column: &str,
) -> Result<()> {
    // Create the R-tree anew instead of deleting its rows. Deleting them walks
    // the old tree, which fails if it is damaged.
    conn.execute_batch(&gpkg_rtree_drop_sql(table, geom_column))?;
    conn.execute_batch(&gpkg_rtree_create_sql(table, geom_column))?;
    conn.execute_batch(&gpkg_rtree_load_sql(table, geom_column, id_column))?;
    Ok(())
}

/// Whether the feature table has triggers of the R-tree of the geometry
/// column, i.e. whether the R-tree is its own (see `SQL_RTREE_TRIGGER_EXISTS`).
pub(crate) fn has_rtree(conn: &Connection, table: &str, geom_column: &str) -> Result<bool> {
    Ok(conn.query_row(
        SQL_RTREE_TRIGGER_EXISTS,
        [table, &rtree_name(table, geom_column)],
        |row| row.get(0),
    )?)
}

/// Drop the triggers that update the R-tree on every change of the feature
/// table, and return their CREATE statements for putting them back as they
/// were. There are none if the table has no R-tree.
pub(crate) fn drop_rtree_triggers(
    conn: &Connection,
    table: &str,
    geom_column: &str,
) -> Result<Vec<String>> {
    let triggers = conn
        .prepare(SQL_SELECT_RTREE_TRIGGERS)?
        .query_map([table, &rtree_name(table, geom_column)], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;

    let mut create_sqls = Vec::with_capacity(triggers.len());
    for (name, sql) in triggers {
        conn.execute_batch(&sql_drop_trigger(&name))?;
        create_sqls.push(sql);
    }
    Ok(create_sqls)
}
