use crate::error::{GpkgError, Result};
use crate::ogc_sql::{RowRange, sql_is_key_greater};
use rusqlite::ffi;
use rusqlite::types::Value;

/// A query that reads a table in pages, in the order of its primary key.
///
/// Each page starts after the last key of the previous page, so SQLite seeks to
/// it. With `OFFSET`, it would step over all the previous rows for every page,
/// and rows inserted or deleted between two pages would shift the later ones.
pub(crate) struct PagedQuery<'a> {
    first: rusqlite::Statement<'a>,
    next: rusqlite::Statement<'a>,
    /// Compares two primary keys.
    is_greater: rusqlite::Statement<'a>,
    /// The position of the primary key in the rows.
    key_index: usize,
    page_size: u32,
    /// The last primary key of the previous page. `None` before the first page.
    last_key: Option<Value>,
}

/// The primary key of the table that a [`PagedQuery`] reads.
pub(crate) struct PageKey<'a> {
    pub(crate) table_name: &'a str,
    pub(crate) column_name: &'a str,
    /// The position of the column in the rows that the query returns.
    pub(crate) row_index: usize,
}

impl<'a> PagedQuery<'a> {
    /// `build_sql` returns the `SELECT` statement for a range of rows.
    ///
    /// This returns [`GpkgError::InvalidBatchSize`] if `page_size` is zero.
    pub(crate) fn new<F>(
        conn: &'a rusqlite::Connection,
        page_size: u32,
        key: PageKey<'_>,
        build_sql: F,
    ) -> Result<Self>
    where
        F: Fn(RowRange) -> String,
    {
        if page_size == 0 {
            return Err(GpkgError::InvalidBatchSize);
        }

        // SQLite has to compare the keys, because they can be of any type, and
        // the order depends on the collation of the column. This is a statement
        // of its own, because one more column in the others would exceed the
        // limit of SQLite for a table that has as many columns as allowed.
        let (_, collation, ..) =
            conn.column_metadata(Some("main"), key.table_name, key.column_name)?;
        let collation = collation.map_or("BINARY".into(), |c| c.to_string_lossy().into_owned());

        // The first page needs its own statement, because the key can be of any
        // type, and there is no value that sorts before all the others.
        Ok(Self {
            first: conn.prepare(&build_sql(RowRange::First(page_size)))?,
            next: conn.prepare(&build_sql(RowRange::After(page_size)))?,
            is_greater: conn.prepare(&sql_is_key_greater(&collation))?,
            key_index: key.row_index,
            page_size,
            last_key: None,
        })
    }

    /// The maximum number of rows in a page. Only the last page has fewer.
    pub(crate) fn page_size(&self) -> usize {
        self.page_size as usize
    }

    /// The number of rows to reserve memory for before reading the current page.
    ///
    /// This is zero for the first page, because the page size can be much larger
    /// than the table, e.g. `u32::MAX` to read everything at once. A later page
    /// follows a full one, so that many rows are known to fit in memory.
    pub(crate) fn rows_to_reserve(&self) -> usize {
        match self.last_key {
            None => 0,
            Some(_) => self.page_size(),
        }
    }

    /// Call `f` for each row of the current page. This visits the same page
    /// until [`advance()`](Self::advance) is called.
    ///
    /// This returns `SQLITE_CORRUPT` if the page goes back to the rows that were
    /// already read, which happens only if the b-tree is corrupt. Otherwise,
    /// the pages might never end.
    ///
    /// SQLite does not find this by itself, because it uses the condition in
    /// `WHERE` only to seek in the b-tree, and does not compare the keys of the
    /// rows that follow.
    ///
    /// Only the first row and the last row of a full page are checked, because
    /// checking every row is slow. The last one is what ensures that the pages
    /// end: only a full page is followed by another one, and it always ends at a
    /// greater key than the previous one. The first one usually finds the
    /// problem a page earlier.
    pub(crate) fn for_each_row<F>(&mut self, mut f: F) -> Result<()>
    where
        F: FnMut(&rusqlite::Row<'_>) -> Result<()>,
    {
        let page_size = self.page_size();
        let mut n_rows = 0;
        let mut rows = match &self.last_key {
            None => self.first.query([])?,
            Some(key) => self.next.query([key])?,
        };
        while let Some(row) = rows.next()? {
            n_rows += 1;
            if let Some(last_key) = &self.last_key
                && (n_rows == 1 || n_rows == page_size)
            {
                let key = row.get_ref(self.key_index)?;
                let is_after_previous_page: bool = self
                    .is_greater
                    .query_row(rusqlite::params![key, last_key], |row| row.get(0))?;
                if !is_after_previous_page {
                    return Err(out_of_order_error());
                }
            }
            f(row)?;
        }
        Ok(())
    }

    /// Move to the page after `last_key`, the primary key of the last row of
    /// the current page. It must not be NULL, which compares to nothing.
    pub(crate) fn advance(&mut self, last_key: Value) {
        self.last_key = Some(last_key);
    }
}

fn out_of_order_error() -> GpkgError {
    rusqlite::Error::SqliteFailure(
        ffi::Error::new(ffi::SQLITE_CORRUPT),
        Some("database disk image is malformed: primary keys are out of order".to_string()),
    )
    .into()
}

#[cfg(test)]
pub(crate) mod tests {
    use crate::{Gpkg, GpkgError, Result};

    /// Corrupt a table or an index of six rows, so that reading it in pages
    /// never ends unless the order is checked.
    pub(crate) fn corrupt_to_loop(gpkg: &Gpkg, btree_name: &str) -> Result<Gpkg> {
        /// The original positions of the rows. The search for the rows after
        /// the first key finds the third row, and the first key comes again
        /// after that.
        const ORDER: [usize; 6] = [0, 0, 1, 0, 0, 0];
        const TABLE_LEAF: u8 = 13;
        const INDEX_LEAF: u8 = 10;
        const HEADER_SIZE: usize = 8;

        let root_page: u32 = gpkg.conn.query_row(
            "SELECT rootpage FROM sqlite_schema WHERE name = ?1",
            [btree_name],
            |row| row.get(0),
        )?;
        let page_size: u32 = gpkg
            .conn
            .query_row("PRAGMA page_size", [], |row| row.get(0))?;

        let page_size = page_size as usize;

        let mut bytes = gpkg.to_bytes()?;
        let page = &mut bytes[(root_page as usize - 1) * page_size..][..page_size];
        assert!([TABLE_LEAF, INDEX_LEAF].contains(&page[0]));
        // The header is followed by the 2-byte offsets of the rows, in the
        // order of the key.
        assert_eq!(page[3..5], (ORDER.len() as u16).to_be_bytes());
        let offsets = page[HEADER_SIZE..][..ORDER.len() * 2].to_vec();
        for (i, &row) in ORDER.iter().enumerate() {
            page[HEADER_SIZE + i * 2..][..2].copy_from_slice(&offsets[row * 2..][..2]);
        }
        Gpkg::from_bytes(bytes)
    }

    pub(crate) fn assert_corrupt(error: &GpkgError) {
        assert!(
            matches!(error, GpkgError::Sql(e)
                if e.sqlite_error_code() == Some(rusqlite::ErrorCode::DatabaseCorrupt)),
            "{error:?}"
        );
    }
}
