//! Maintenance of the R-tree spatial index in bulk.
//!
//! The spatial index of a GeoPackage layer is an SQLite R\*Tree virtual table
//! (`rtree_<table>_<column>`) that triggers on the feature table keep in sync,
//! so every change of a row updates the R-tree. For many changes, it is cheaper
//! to drop the triggers for the time being and to fill the R-tree again from
//! the feature table when the changes are done.

use crate::error::Result;
use crate::ogc_sql::{
    SQL_BEGIN_IMMEDIATE, SQL_COMMIT, SQL_RELEASE_SAVEPOINT, SQL_ROLLBACK,
    SQL_ROLLBACK_TO_SAVEPOINT, SQL_RTREE_TRIGGER_EXISTS, SQL_SAVEPOINT, SQL_SELECT_RTREE_TRIGGERS,
    gpkg_rtree_clear_sql, gpkg_rtree_load_sql, rtree_name, sql_drop_trigger,
};
use rusqlite::Connection;

/// Rebuild the R-tree of a geometry column from the rows of the feature table.
///
/// The R-tree must exist. Run this in a [`WriteTransaction`].
pub(crate) fn rebuild_rtree(
    conn: &Connection,
    table: &str,
    geom_column: &str,
    id_column: &str,
) -> Result<()> {
    conn.execute_batch(&gpkg_rtree_clear_sql(table, geom_column))?;
    conn.execute_batch(&gpkg_rtree_load_sql(table, geom_column, id_column))?;
    Ok(())
}

/// A write transaction that is rolled back unless it is committed.
///
/// On a connection that is not in a transaction, this is a transaction of its
/// own. Within a transaction (e.g. another `WriteTransaction`), it is a
/// savepoint, which is committed for good only when that transaction is.
pub(crate) struct WriteTransaction<'a> {
    conn: &'a Connection,
    /// Whether this is a savepoint within a transaction.
    is_nested: bool,
    is_open: bool,
}

impl<'a> WriteTransaction<'a> {
    pub(crate) fn new(conn: &'a Connection) -> Result<Self> {
        let is_nested = !conn.is_autocommit();
        // IMMEDIATE takes the write lock right away, waiting for it as long as
        // the busy timeout allows. A transaction that reads first and takes
        // the lock at its first write fails there with SQLITE_BUSY, without
        // waiting, if another connection has written in the meantime.
        conn.execute_batch(if is_nested {
            SQL_SAVEPOINT
        } else {
            SQL_BEGIN_IMMEDIATE
        })?;
        Ok(Self {
            conn,
            is_nested,
            is_open: true,
        })
    }

    pub(crate) fn commit(mut self) -> Result<()> {
        // If this fails, it is rolled back when `self` is dropped. A COMMIT
        // fails with SQLITE_BUSY while another connection is reading, for
        // example, and leaves the transaction open.
        self.conn.execute_batch(if self.is_nested {
            SQL_RELEASE_SAVEPOINT
        } else {
            SQL_COMMIT
        })?;
        self.is_open = false;
        Ok(())
    }
}

impl Drop for WriteTransaction<'_> {
    fn drop(&mut self) {
        if self.is_open {
            // A transaction must end with ROLLBACK: unlike releasing a
            // savepoint that starts a transaction, which is a commit, it
            // does not fail when the commit did.
            let _ = self.conn.execute_batch(if self.is_nested {
                SQL_ROLLBACK_TO_SAVEPOINT
            } else {
                SQL_ROLLBACK
            });
        }
    }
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

/// A feature table whose R-tree is not maintained for the time being.
///
/// [`begin()`][Self::begin] drops the triggers that update the R-tree on every
/// change of the table, and [`finish()`][Self::finish] rebuilds the R-tree at
/// once and puts the triggers back as they were. Everything in between,
/// including the changes of the table, is in one transaction, which is rolled
/// back if this is dropped without `finish()`.
///
/// On a table without an R-tree, this is only the transaction.
pub(crate) struct DeferredRtree<'a> {
    transaction: WriteTransaction<'a>,
    table: &'a str,
    geom_column: &'a str,
    id_column: &'a str,
    /// The CREATE statements of the dropped triggers.
    trigger_sqls: Vec<String>,
}

impl<'a> DeferredRtree<'a> {
    pub(crate) fn begin(
        conn: &'a Connection,
        table: &'a str,
        geom_column: &'a str,
        id_column: &'a str,
    ) -> Result<Self> {
        let transaction = WriteTransaction::new(conn)?;

        let triggers = conn
            .prepare(SQL_SELECT_RTREE_TRIGGERS)?
            .query_map([table, &rtree_name(table, geom_column)], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;

        let mut trigger_sqls = Vec::with_capacity(triggers.len());
        for (name, sql) in triggers {
            conn.execute_batch(&sql_drop_trigger(&name))?;
            trigger_sqls.push(sql);
        }

        Ok(Self {
            transaction,
            table,
            geom_column,
            id_column,
            trigger_sqls,
        })
    }

    pub(crate) fn finish(self) -> Result<()> {
        let conn = self.transaction.conn;
        if !self.trigger_sqls.is_empty() {
            rebuild_rtree(conn, self.table, self.geom_column, self.id_column)?;
            for sql in &self.trigger_sqls {
                conn.execute_batch(sql)?;
            }
        }
        self.transaction.commit()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn write_transaction_rolls_back_unless_committed() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE t (x)").unwrap();
        let count = || -> i64 {
            conn.query_row("SELECT count(*) FROM t", [], |row| row.get(0))
                .unwrap()
        };

        {
            let _transaction = WriteTransaction::new(&conn).unwrap();
            conn.execute_batch("INSERT INTO t VALUES (1)").unwrap();
        }
        assert_eq!(count(), 0);
        assert!(conn.is_autocommit());

        let transaction = WriteTransaction::new(&conn).unwrap();
        assert!(!conn.is_autocommit());
        conn.execute_batch("INSERT INTO t VALUES (1)").unwrap();
        transaction.commit().unwrap();
        assert_eq!(count(), 1);
        assert!(conn.is_autocommit());

        // Nested: the inner one is rolled back, the outer one is kept.
        let outer = WriteTransaction::new(&conn).unwrap();
        conn.execute_batch("INSERT INTO t VALUES (2)").unwrap();
        {
            let _inner = WriteTransaction::new(&conn).unwrap();
            conn.execute_batch("INSERT INTO t VALUES (3)").unwrap();
        }
        assert_eq!(count(), 2);
        let inner = WriteTransaction::new(&conn).unwrap();
        conn.execute_batch("INSERT INTO t VALUES (4)").unwrap();
        inner.commit().unwrap();
        // The inner one is not committed for good before the outer one is.
        assert!(!conn.is_autocommit());
        outer.commit().unwrap();
        assert_eq!(count(), 3);
        assert!(conn.is_autocommit());

        // Nested, with the outer one rolled back: nothing is kept.
        {
            let _outer = WriteTransaction::new(&conn).unwrap();
            let inner = WriteTransaction::new(&conn).unwrap();
            conn.execute_batch("INSERT INTO t VALUES (5)").unwrap();
            inner.commit().unwrap();
        }
        assert_eq!(count(), 3);
        assert!(conn.is_autocommit());
    }

    /// A path of a database file that does not exist yet.
    fn temporary_database_path(name: &str) -> std::path::PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("time")
            .as_nanos();
        std::env::temp_dir().join(format!("rusqlite_gpkg_{name}_{nanos}.sqlite"))
    }

    #[test]
    fn write_transaction_ends_even_if_the_commit_fails() {
        let path = temporary_database_path("commit_fails");
        let writer = Connection::open(&path).unwrap();
        writer.busy_timeout(std::time::Duration::ZERO).unwrap();
        writer
            .execute_batch("CREATE TABLE t (x); INSERT INTO t VALUES (0)")
            .unwrap();
        let count = |conn: &Connection| -> i64 {
            conn.query_row("SELECT count(*) FROM t", [], |row| row.get(0))
                .unwrap()
        };

        // A reader in the middle of a read. With a rollback journal (the
        // default), nothing can be committed until it is done.
        let reader = Connection::open(&path).unwrap();
        reader.execute_batch("BEGIN").unwrap();
        assert_eq!(count(&reader), 1);

        let transaction = WriteTransaction::new(&writer).unwrap();
        writer.execute_batch("INSERT INTO t VALUES (1)").unwrap();
        let result = transaction.commit();
        assert!(
            matches!(
                &result,
                Err(crate::GpkgError::Sql(rusqlite::Error::SqliteFailure(error, _)))
                    if error.code == rusqlite::ErrorCode::DatabaseBusy
            ),
            "{result:?}"
        );
        // The transaction is over, and its change is undone.
        assert!(writer.is_autocommit());
        assert_eq!(count(&writer), 1);

        // Once the reader is done, the connection writes and commits as usual.
        reader.execute_batch("COMMIT").unwrap();
        let transaction = WriteTransaction::new(&writer).unwrap();
        writer.execute_batch("INSERT INTO t VALUES (2)").unwrap();
        transaction.commit().unwrap();
        assert!(writer.is_autocommit());
        assert_eq!(count(&reader), 2);

        drop((writer, reader));
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn write_transaction_takes_the_write_lock_at_once() {
        let path = temporary_database_path("write_lock");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE t (x)")
            .unwrap();
        let other = Connection::open(&path).unwrap();
        other.busy_timeout(std::time::Duration::ZERO).unwrap();

        let transaction = WriteTransaction::new(&conn).unwrap();
        // The transaction reads first, as a rebuild of an R-tree does. If
        // another connection could write now, the write below would fail
        // because the transaction would have read an outdated database.
        let count: i64 = conn
            .query_row("SELECT count(*) FROM t", [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, 0);
        let result = other.execute_batch("INSERT INTO t VALUES (1)");
        assert!(
            matches!(
                &result,
                Err(rusqlite::Error::SqliteFailure(error, _))
                    if error.code == rusqlite::ErrorCode::DatabaseBusy
            ),
            "{result:?}"
        );
        conn.execute_batch("INSERT INTO t VALUES (2)").unwrap();
        transaction.commit().unwrap();

        // The other connection can write again.
        other.execute_batch("INSERT INTO t VALUES (3)").unwrap();
        let count: i64 = conn
            .query_row("SELECT count(*) FROM t", [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, 2);

        drop((conn, other));
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
        }
    }
}
