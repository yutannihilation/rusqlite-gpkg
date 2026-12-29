use super::layer_reader::read_id;
use super::transaction::Transaction;
use crate::error::Result;
use crate::ogc_sql::{SQL_PRIMARY_KEY_SOURCE, sql_returning};
use rusqlite::{Connection, PrepFlags, Statement};
use std::rc::Rc;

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

impl PrimaryKeySource {
    /// Look up where the primary key of a row inserted into a table comes from.
    pub(super) fn of(conn: &Connection, table_name: &str) -> Result<Self> {
        let (is_rowid, has_default) = conn
            .prepare_cached(SQL_PRIMARY_KEY_SOURCE)?
            .query_row([table_name], |row| Ok((row.get(0)?, row.get(1)?)))?;
        Ok(match (is_rowid, has_default) {
            (true, _) => Self::RowId,
            (false, true) => Self::Default,
            (false, false) => Self::Unassigned,
        })
    }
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
        self.run_prepared(conn, &mut *conn.prepare_cached(&self.sql)?, params)
    }

    /// Prepare the statement to insert many rows.
    pub(super) fn keep(&self, conn: &Rc<Connection>) -> Result<KeptInsertStatement> {
        let stmt = StatementCell::try_new(conn.clone(), |conn| {
            conn.prepare_with_flags(&self.sql, PrepFlags::SQLITE_PREPARE_PERSISTENT)
        })?;
        Ok(KeptInsertStatement {
            sql: self.sql.clone(),
            stmt,
        })
    }

    /// The same as [`run()`](Self::run), with a statement that
    /// [`keep()`](Self::keep) returned.
    pub(super) fn run_kept(
        &self,
        kept: &mut KeptInsertStatement,
        params: impl rusqlite::Params,
    ) -> Result<i64> {
        kept.stmt
            .with_dependent_mut(|conn, stmt| self.run_prepared(conn, stmt, params))
    }

    fn run_prepared(
        &self,
        conn: &Connection,
        stmt: &mut Statement<'_>,
        params: impl rusqlite::Params,
    ) -> Result<i64> {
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

self_cell::self_cell!(
    /// A prepared statement and the connection that it borrows from.
    struct StatementCell {
        owner: Rc<Connection>,
        #[not_covariant]
        dependent: Statement,
    }

    impl {Debug}
);

/// An [`InsertStatement`] that stays prepared between the rows. Looking it up in
/// the statement cache of `rusqlite` for every row takes a noticeable part of
/// the time of inserting one.
///
/// Between the rows, the statement is reset, so it doesn't prevent a commit, a
/// rollback, or a change of the schema.
#[derive(Debug)]
pub(super) struct KeptInsertStatement {
    sql: String,
    stmt: StatementCell,
}

impl KeptInsertStatement {
    /// Whether this was prepared from an equal statement. Two handles of a layer
    /// can have different ones, if the table was changed after one was opened.
    pub(super) fn is_for(&self, statement: &InsertStatement) -> bool {
        self.sql == statement.sql
    }
}
