use crate::error::{GpkgError, Result};
use crate::ogc_sql::RowRange;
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

    /// Return an error if the primary key of `row`, a row of the current page,
    /// is not greater than the last one of the previous page.
    ///
    /// This happens only if the b-tree is corrupt. Call this for each row before
    /// [`advance()`](Self::advance). Otherwise, the pages can go back to the
    /// rows that were already read, and never end.
    pub(crate) fn check_order(row: &rusqlite::Row<'_>) -> Result<()> {
        // `RowRange` adds the result of the comparison as the last column.
        let is_after_previous_page: bool = row.get(row.as_ref().column_count() - 1)?;
        if is_after_previous_page {
            return Ok(());
        }
        Err(rusqlite::Error::SqliteFailure(
            ffi::Error::new(ffi::SQLITE_CORRUPT),
            Some("database disk image is malformed: primary keys are out of order".to_string()),
        )
        .into())
    }

    /// Move to the page after `last_key`, the primary key of the last row of
    /// the current page. It must not be NULL, which compares to nothing.
    pub(crate) fn advance(&mut self, last_key: Value) {
        self.last_key = Some(last_key);
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use crate::{Gpkg, Result};

    /// With this order of six rows for [`reorder_rows()`], both a table and an
    /// index return the same pages forever, unless the order is checked: the
    /// search for the rows after the first key finds the third row, and the
    /// first key comes again after that.
    pub(crate) const LOOPING_ORDER: [usize; 6] = [0, 0, 1, 0, 0, 0];

    /// Corrupt a table or an index, so that its `i`-th row is the one that was
    /// at `order[i]`.
    ///
    /// The b-tree must consist of a single page, i.e. have only a few rows.
    pub(crate) fn reorder_rows(gpkg: &Gpkg, btree_name: &str, order: &[usize]) -> Result<Gpkg> {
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
        assert_eq!(page[3..5], (order.len() as u16).to_be_bytes());
        let offsets = page[HEADER_SIZE..][..order.len() * 2].to_vec();
        for (i, &row) in order.iter().enumerate() {
            page[HEADER_SIZE + i * 2..][..2].copy_from_slice(&offsets[row * 2..][..2]);
        }
        Gpkg::from_bytes(bytes)
    }
}
