use crate::error::{GpkgError, Result};
use crate::ogc_sql::RowRange;
use rusqlite::types::Value;

/// A query that reads a table in pages, in the order of its primary key.
///
/// Each page starts after the last key of the previous page, so SQLite seeks to
/// it. With `OFFSET`, it would step over all the previous rows for every page,
/// and rows inserted or deleted between two pages would shift the later ones.
pub(crate) struct PagedQuery<'a> {
    first: rusqlite::Statement<'a>,
    next: rusqlite::Statement<'a>,
    page_size: u32,
    /// The last primary key of the previous page. `None` before the first page.
    last_key: Option<Value>,
}

impl<'a> PagedQuery<'a> {
    /// `build_sql` returns the `SELECT` statement for a range of rows.
    ///
    /// This returns [`GpkgError::InvalidBatchSize`] if `page_size` is zero.
    pub(crate) fn new<F>(
        conn: &'a rusqlite::Connection,
        page_size: u32,
        build_sql: F,
    ) -> Result<Self>
    where
        F: Fn(RowRange) -> String,
    {
        if page_size == 0 {
            return Err(GpkgError::InvalidBatchSize);
        }

        // The first page needs its own statement, because the key can be of any
        // type, and there is no value that sorts before all the others.
        Ok(Self {
            first: conn.prepare(&build_sql(RowRange::First(page_size)))?,
            next: conn.prepare(&build_sql(RowRange::After(page_size)))?,
            page_size,
            last_key: None,
        })
    }

    /// The maximum number of rows in a page. Only the last page has fewer.
    pub(crate) fn page_size(&self) -> usize {
        self.page_size as usize
    }

    /// Query the current page. This returns the same page until
    /// [`advance()`](Self::advance) is called.
    pub(crate) fn query(&mut self) -> rusqlite::Result<rusqlite::Rows<'_>> {
        match &self.last_key {
            None => self.first.query([]),
            Some(key) => self.next.query([key]),
        }
    }

    /// Move to the page after `last_key`, the primary key of the last row of
    /// the current page. It must not be NULL, which compares to nothing.
    pub(crate) fn advance(&mut self, last_key: Value) {
        self.last_key = Some(last_key);
    }
}
