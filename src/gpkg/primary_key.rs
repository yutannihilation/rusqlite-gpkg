use super::layer_reader::read_id;
use super::transaction::Transaction;
use crate::error::Result;
use crate::ogc_sql::sql_returning;
use rusqlite::Connection;

/// Where the primary key of an inserted row comes from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PrimaryKeySource {
    /// The key is `INTEGER PRIMARY KEY`, an alias of the rowid, which SQLite
    /// assigns. This is the only one that the GeoPackage spec allows.
    RowId,
    /// The key has a default value, which can be of any type.
    Default,
    /// Nothing gives a value to the key, so it would be NULL.
    Unassigned,
}

/// A statement that inserts a row, and gives its primary key.
#[derive(Debug)]
pub(super) struct InsertStatement {
    sql: String,
    source: PrimaryKeySource,
}

impl InsertStatement {
    /// `sql` is the statement without a `RETURNING` clause.
    pub(super) fn new(mut sql: String, source: PrimaryKeySource, primary_key: &str) -> Self {
        // The rowid needs no such clause, which would make the insertion slower.
        if source == PrimaryKeySource::Default {
            sql.push_str(&sql_returning(primary_key));
        }
        Self { sql, source }
    }

    /// Whether an inserted row gets a primary key by itself. If not, don't run
    /// the statement.
    pub(super) fn assigns_primary_key(&self) -> bool {
        self.source != PrimaryKeySource::Unassigned
    }

    /// Insert a row, and return its primary key. If this fails, no row is
    /// inserted.
    pub(super) fn run(&self, conn: &Connection, params: impl rusqlite::Params) -> Result<i64> {
        let mut stmt = conn.prepare_cached(&self.sql)?;
        if self.source != PrimaryKeySource::Default {
            return Ok(stmt.insert(params)?);
        }

        // The row is already inserted when its key turns out not to be an integer.
        let tx = Transaction::begin(conn)?;
        let id = stmt.query_one(params, |row| Ok(read_id(row, 0)))??;
        tx.commit()?;
        Ok(id)
    }
}
