//! Bulk construction of the R-tree spatial index, written in Rust.
//!
//! The spatial index of a GeoPackage layer is an SQLite R\*Tree virtual table
//! (`rtree_<table>_<column>`) that triggers on the feature table keep in sync.
//! The R\*Tree module only inserts one row at a time: each insertion descends
//! the tree and may split nodes, which dominates the cost of writing many
//! features. It has no way to load a whole tree at once.
//!
//! This module builds the whole tree in memory instead and writes it to the
//! tables in which SQLite stores an R-tree (the "shadow tables"), bypassing the
//! module. GDAL's GeoPackage driver does the same (`sqlite_rtree_bulk_load`).
//! The module is still needed to create the virtual table and to use the index
//! afterwards.
//!
//! `docs/rtree.md` explains all of this at more length, with figures.
//!
//! # How SQLite stores an R-tree
//!
//! For the R-tree `rtree(id, minx, maxx, miny, maxy)` named `<r>`:
//!
//! - `<r>_node(nodeno, data)` has one row per node. The root is always node 1.
//! - `<r>_parent(nodeno, parentnode)` has one row per node except the root.
//! - `<r>_rowid(rowid, nodeno)` maps each indexed row to its leaf node.
//!
//! Every `data` is a blob of the same size (see [`sql_rtree_node_size`]), in
//! big endian:
//!
//! ```text
//! bytes 0..2   u16  depth of the tree (0 if the root is a leaf); root only, otherwise 0
//! bytes 2..4   u16  number of cells in the node
//! bytes 4..    cells of 24 bytes each:
//!                i64  rowid (leaf) or number of the child node
//!                f32  minx, maxx, miny, maxy
//! the rest     zero
//! ```
//!
//! cf. <https://sqlite.org/rtree.html#shadow_tables> and the comment at the
//! top of `ext/rtree/rtree.c` of SQLite.
//!
//! SQLite accepts any tree of this structure, not only the ones its own
//! algorithm produces. What it requires is what `rtreecheck()` verifies: a
//! node has no more cells than fit in it, each cell is within the cell of its
//! parent, and `<r>_parent` and `<r>_rowid` are complete.
//!
//! # How the tree is built
//!
//! The entries are packed bottom-up: sort them along a Hilbert curve, which
//! keeps entries that are close on the curve close in space, and cut the
//! sequence into nodes. The nodes of one level are then packed in the same way
//! into the level above, until a single node, the root, remains.
//!
//! cf. Kamel and Faloutsos, "On Packing R-trees" (1993)
//!
//! The curve runs over the ranks of the entries in X and in Y, not over their
//! coordinates. A curve over the coordinates has a fixed resolution, so a
//! single far outlier (e.g. a broken coordinate) would put all the other
//! entries in one cell of the curve and leave them unsorted, which makes an
//! index that is orders of magnitude slower to query.
//!
//! # Limitations
//!
//! - Only the R-tree of the GeoPackage spec is built in this way. For any
//!   other shape (e.g. `rtree_i32`, or auxiliary columns),
//!   [`rebuild_rtree()`] falls back to SQL.
//! - A geometry that this crate can't read (e.g. a curve, which another tool
//!   can store with the `gpkg_geom_CIRCULARSTRING` extension) is indexed by
//!   the envelope in its header. If it has none, the row keeps the entry that
//!   it has in the R-tree. Without either, the rebuild fails.
//! - The R\*Tree module must not be reading the R-tree while it is replaced,
//!   i.e. no query on the R-tree may be in progress on the connection. This
//!   crate never leaves one open.
//! - SQLite refuses to write shadow tables on a connection in the defensive
//!   mode (`SQLITE_DBCONFIG_DEFENSIVE`); the rebuild fails with that error.

use crate::error::Result;
use crate::gpkg::{GpkgHeaderExtent, gpkg_geometry_header_extent};
use crate::ogc_sql::{
    SQL_BEGIN_IMMEDIATE, SQL_COMMIT, SQL_RELEASE_SAVEPOINT, SQL_ROLLBACK,
    SQL_ROLLBACK_TO_SAVEPOINT, SQL_RTREE_COLUMN_COUNTS, SQL_RTREE_TRIGGER_EXISTS, SQL_SAVEPOINT,
    SQL_SELECT_RTREE_TRIGGERS, gpkg_rtree_clear_sql, gpkg_rtree_load_sql, rtree_name,
    sql_drop_trigger, sql_rtree_clear_shadow_tables, sql_rtree_insert_node,
    sql_rtree_insert_parent, sql_rtree_insert_rowid, sql_rtree_node_size,
    sql_select_id_and_geometry, sql_select_rtree_entry,
};
use crate::sql_functions::gpkg_geometry_bounds;
use rusqlite::Connection;
use rusqlite::OptionalExtension;
use std::cmp::Ordering;

/// Bytes of the header of a node: the depth and the number of cells.
const NODE_HEADER_SIZE: usize = 4;
/// Bytes of a cell of a 2-dimensional R-tree: an `i64` and four `f32`s.
const CELL_SIZE: usize = 24;

/// How full the nodes are packed: 9/10 of what fits in a node. Leaving some
/// room lets later insertions go into a node without splitting it right away.
const FILL_NUMERATOR: usize = 9;
const FILL_DENOMINATOR: usize = 10;

/// A cell of a node: a bounding box and what it is the box of.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct Cell {
    /// The rowid of the indexed row (in a leaf), or the index of the child node
    /// within its level (above the leaves).
    id: i64,
    minx: f32,
    maxx: f32,
    miny: f32,
    maxy: f32,
}

impl Cell {
    /// The cell that SQLite would store for the given row.
    pub(crate) fn new(id: i64, minx: f64, maxx: f64, miny: f64, maxy: f64) -> Self {
        Self {
            id,
            minx: round_down(minx),
            maxx: round_up(maxx),
            miny: round_down(miny),
            maxy: round_up(maxy),
        }
    }

    // Twice the center. The sum of two `f32`s cannot overflow in `f64`.
    fn center_x(&self) -> f64 {
        f64::from(self.minx) + f64::from(self.maxx)
    }

    fn center_y(&self) -> f64 {
        f64::from(self.miny) + f64::from(self.maxy)
    }

    // The orders are total, so that the same entries always make the same tree.
    fn cmp_by_x(&self, other: &Self) -> Ordering {
        self.center_x()
            .total_cmp(&other.center_x())
            .then_with(|| self.center_y().total_cmp(&other.center_y()))
            .then_with(|| self.id.cmp(&other.id))
    }

    fn cmp_by_y(&self, other: &Self) -> Ordering {
        self.center_y()
            .total_cmp(&other.center_y())
            .then_with(|| self.center_x().total_cmp(&other.center_x()))
            .then_with(|| self.id.cmp(&other.id))
    }

    /// The cell of a parent node for the node of the given cells.
    fn enclosing(id: i64, cells: &[Cell]) -> Self {
        let mut enclosing = Cell { id, ..cells[0] };
        for cell in &cells[1..] {
            enclosing.minx = enclosing.minx.min(cell.minx);
            enclosing.maxx = enclosing.maxx.max(cell.maxx);
            enclosing.miny = enclosing.miny.min(cell.miny);
            enclosing.maxy = enclosing.maxy.max(cell.maxy);
        }
        enclosing
    }
}

// An R-tree stores coordinates as `f32`, so a bounding box in `f64` is rounded
// outwards so that it still contains the geometry: to the nearest `f32`, and if
// that is on the wrong side, one step further. This is what SQLite does
// (`rtreeValueDown()` and `rtreeValueUp()` in `rtree.c`), so that the cells are
// bit for bit the ones that the triggers would insert. (Older versions of
// SQLite rounded a little further, which makes no difference to the queries.)

fn round_down(d: f64) -> f32 {
    let d = nan_to_zero(d);
    let f = d as f32;
    if f64::from(f) > d { step_down(f) } else { f }
}

fn round_up(d: f64) -> f32 {
    let d = nan_to_zero(d);
    let f = d as f32;
    if f64::from(f) < d { step_up(f) } else { f }
}

// The next `f32` below or above: a step of the bits away from or towards zero,
// depending on the sign.
const SIGN_BIT: u32 = 0x8000_0000;

fn step_down(f: f32) -> f32 {
    let bits = f.to_bits();
    f32::from_bits(if bits & SIGN_BIT != 0 {
        bits.wrapping_add(1)
    } else {
        bits.wrapping_sub(1)
    })
}

fn step_up(f: f32) -> f32 {
    let bits = f.to_bits();
    f32::from_bits(if bits & SIGN_BIT != 0 {
        bits.wrapping_sub(1)
    } else {
        bits.wrapping_add(1)
    })
}

// SQLite turns a NaN into NULL when a function such as `ST_MinX()` returns it,
// and the R-tree reads NULL as 0.
fn nan_to_zero(d: f64) -> f64 {
    if d.is_nan() { 0.0 } else { d }
}

/// One level of a packed tree.
struct Level {
    /// The cells of all the nodes of the level, node by node.
    cells: Vec<Cell>,
    /// The number of cells of each node. The sum is the length of `cells`.
    node_sizes: Vec<usize>,
}

/// Pack the entries into a tree, from the leaves (the first level) up to the
/// root (the last level, which has exactly one node). `max_cells` is the
/// number of cells that fit in a node.
///
/// Above the leaves, the `id` of a cell is the index of its child node within
/// the level below.
fn pack(entries: Vec<Cell>, max_cells: usize) -> Vec<Level> {
    let mut levels = Vec::new();
    let mut cells = entries;
    loop {
        let node_sizes = sort_into_nodes(&mut cells, max_cells);
        if node_sizes.len() == 1 {
            levels.push(Level { cells, node_sizes });
            return levels;
        }

        let mut parent_cells = Vec::with_capacity(node_sizes.len());
        let mut start = 0;
        for (index, &size) in node_sizes.iter().enumerate() {
            parent_cells.push(Cell::enclosing(index as i64, &cells[start..start + size]));
            start += size;
        }
        levels.push(Level { cells, node_sizes });
        cells = parent_cells;
    }
}

/// Reorder the cells so that each run of consecutive cells makes a node, and
/// return the lengths of the runs.
///
/// The cells are spread evenly over the nodes, so no node is left nearly empty.
fn sort_into_nodes(cells: &mut [Cell], max_cells: usize) -> Vec<usize> {
    let count = cells.len();
    // This includes the empty tree, whose root has no cells.
    if count <= max_cells {
        return vec![count];
    }

    // At least 2, or the levels would never shrink to a root.
    let cells_per_node = (max_cells * FILL_NUMERATOR)
        .div_ceil(FILL_DENOMINATOR)
        .max(2);
    let node_count = count.div_ceil(cells_per_node);

    sort_along_hilbert_curve(cells);

    (0..node_count)
        .map(|node| count / node_count + usize::from(node < count % node_count))
        .collect()
}

/// Reorder the cells along a Hilbert curve over their ranks in X and in Y.
fn sort_along_hilbert_curve(cells: &mut [Cell]) {
    let count = cells.len();
    // The rank of a cell among `count`, scaled to the grid of the curve.
    let grid_position =
        |rank: usize| (rank as u64 * u64::from(HILBERT_GRID_SIZE) / count as u64) as u32;

    // `order` is sorted three times: by X and by Y to rank the cells, and
    // then along the curve. `keys` is indexed by the cell.
    let mut order: Vec<usize> = (0..count).collect();
    let mut keys = vec![0_u32; count];

    order.sort_unstable_by(|&a, &b| cells[a].cmp_by_x(&cells[b]));
    for (rank, &index) in order.iter().enumerate() {
        keys[index] = grid_position(rank);
    }
    order.sort_unstable_by(|&a, &b| cells[a].cmp_by_y(&cells[b]));
    for (rank, &index) in order.iter().enumerate() {
        keys[index] = hilbert_index(keys[index], grid_position(rank));
    }
    order.sort_unstable_by_key(|&index| (keys[index], cells[index].id));

    // Move each cell to its place, i.e. `order[i]` to `i`, following the
    // cycles of the permutation so that no second copy of the cells is needed.
    for start in 0..count {
        let first = cells[start];
        let mut to = start;
        loop {
            let from = std::mem::replace(&mut order[to], to);
            if from == start {
                cells[to] = first;
                break;
            }
            cells[to] = cells[from];
            to = from;
        }
    }
}

/// The side of the grid that the Hilbert curve runs over, in cells.
const HILBERT_GRID_SIZE: u32 = 1 << 16;

/// The position of the cell `(x, y)` of the grid along the Hilbert curve.
// cf. https://en.wikipedia.org/wiki/Hilbert_curve#Applications_and_mapping_algorithms
fn hilbert_index(mut x: u32, mut y: u32) -> u32 {
    let mut index = 0;
    let mut side = HILBERT_GRID_SIZE / 2;
    while side > 0 {
        let right = u32::from(x & side != 0);
        let upper = u32::from(y & side != 0);
        // The quadrants are visited in the order of (0, 0), (0, 1), (1, 1),
        // and (1, 0).
        index += side * side * ((3 * right) ^ upper);
        // Turn the quadrant so that the curve in it starts and ends where
        // the curve of the whole grid does.
        if upper == 0 {
            if right == 1 {
                x = HILBERT_GRID_SIZE - 1 - x;
                y = HILBERT_GRID_SIZE - 1 - y;
            }
            std::mem::swap(&mut x, &mut y);
        }
        side /= 2;
    }
    index
}

/// Write a node in the format of `<r>_node.data`. `blob` is the whole node.
fn encode_node(blob: &mut [u8], depth: u16, cells: impl ExactSizeIterator<Item = Cell>) {
    blob.fill(0);
    blob[0..2].copy_from_slice(&depth.to_be_bytes());
    blob[2..4].copy_from_slice(&(cells.len() as u16).to_be_bytes());
    for (cell, bytes) in cells.zip(blob[NODE_HEADER_SIZE..].chunks_exact_mut(CELL_SIZE)) {
        bytes[0..8].copy_from_slice(&cell.id.to_be_bytes());
        bytes[8..12].copy_from_slice(&cell.minx.to_be_bytes());
        bytes[12..16].copy_from_slice(&cell.maxx.to_be_bytes());
        bytes[16..20].copy_from_slice(&cell.miny.to_be_bytes());
        bytes[20..24].copy_from_slice(&cell.maxy.to_be_bytes());
    }
}

/// The size of a node of the R-tree, if the R-tree is the one of the
/// GeoPackage spec, `rtree(id, minx, maxx, miny, maxy)`. `None` means that
/// this module cannot build it.
fn packable_node_size(conn: &Connection, rtree: &str) -> Result<Option<usize>> {
    let (columns, real_columns): (i64, i64) =
        conn.query_row(SQL_RTREE_COLUMN_COUNTS, [rtree], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?;
    if (columns, real_columns) != (5, 4) {
        return Ok(None);
    }

    let node_size: Option<i64> = conn
        .query_row(&sql_rtree_node_size(rtree), [], |row| row.get(0))
        .optional()?
        .flatten();
    // SQLite never makes a node smaller than 448 bytes, so a node that cannot
    // have 2 cells means that the R-tree is broken.
    Ok(node_size
        .and_then(|node_size| usize::try_from(node_size).ok())
        .filter(|node_size| (node_size.saturating_sub(NODE_HEADER_SIZE)) / CELL_SIZE >= 2))
}

/// Replace the content of an R-tree with a packed tree of the given entries.
///
/// `rtree` is the name of the R-tree table, and `node_size` is the one that
/// [`packable_node_size()`] returned for it. The `id`s of the entries must be
/// unique. Run this in a transaction; the three shadow tables are consistent
/// only when all of it is done.
fn write_packed_rtree(
    conn: &Connection,
    rtree: &str,
    node_size: usize,
    entries: Vec<Cell>,
) -> Result<()> {
    let max_cells = (node_size - NODE_HEADER_SIZE) / CELL_SIZE;
    let levels = pack(entries, max_cells);
    let root_level = levels.len() - 1;

    // Number the nodes level by level from the root, which must be node 1, so
    // that every table is filled in the order of its key.
    let mut first_nodenos = vec![0_i64; levels.len()];
    let mut next_nodeno = 1_i64;
    for (level, first_nodeno) in levels.iter().zip(first_nodenos.iter_mut()).rev() {
        *first_nodeno = next_nodeno;
        next_nodeno += level.node_sizes.len() as i64;
    }

    conn.execute_batch(&sql_rtree_clear_shadow_tables(rtree))?;

    let mut insert_node = conn.prepare(&sql_rtree_insert_node(rtree))?;
    let mut insert_parent = conn.prepare(&sql_rtree_insert_parent(rtree))?;
    let mut blob = vec![0_u8; node_size];

    for (level_index, level) in levels.iter().enumerate().rev() {
        let depth = if level_index == root_level {
            root_level as u16
        } else {
            0
        };
        // The cells above the leaves refer to their child by its index within
        // the level below.
        let first_child_nodeno = match level_index {
            0 => None,
            _ => Some(first_nodenos[level_index - 1]),
        };
        // Indexed by the child, to insert the parents in the order of the child.
        let mut parent_nodenos = match level_index {
            0 => Vec::new(),
            _ => vec![0_i64; levels[level_index - 1].node_sizes.len()],
        };

        let mut start = 0;
        for (index, &size) in level.node_sizes.iter().enumerate() {
            let nodeno = first_nodenos[level_index] + index as i64;
            let cells = &level.cells[start..start + size];
            start += size;

            let cells = cells.iter().map(|cell| match first_child_nodeno {
                Some(first_child_nodeno) => {
                    parent_nodenos[cell.id as usize] = nodeno;
                    Cell {
                        id: first_child_nodeno + cell.id,
                        ..*cell
                    }
                }
                None => *cell,
            });
            encode_node(&mut blob, depth, cells);
            insert_node.execute(rusqlite::params![nodeno, blob])?;
        }

        if let Some(first_child_nodeno) = first_child_nodeno {
            for (child_index, parent_nodeno) in parent_nodenos.into_iter().enumerate() {
                insert_parent.execute([first_child_nodeno + child_index as i64, parent_nodeno])?;
            }
        }
    }

    // The leaves are in the order of the tree, not of the rowid.
    let leaves = &levels[0];
    let mut rowid_to_nodeno = Vec::with_capacity(leaves.cells.len());
    let mut cells = leaves.cells.iter();
    for (index, &size) in leaves.node_sizes.iter().enumerate() {
        let nodeno = first_nodenos[0] + index as i64;
        rowid_to_nodeno.extend(cells.by_ref().take(size).map(|cell| (cell.id, nodeno)));
    }
    rowid_to_nodeno.sort_unstable();

    let mut insert_rowid = conn.prepare(&sql_rtree_insert_rowid(rtree))?;
    for (rowid, nodeno) in rowid_to_nodeno {
        insert_rowid.execute([rowid, nodeno])?;
    }

    Ok(())
}

/// Read what the R-tree of a geometry column should contain: the bounding box
/// of every row whose geometry is neither NULL nor empty.
///
/// A table written by another tool can have geometries that this crate can't
/// read, e.g. curves. The triggers only ever read the row that is written, so
/// such a row is no obstacle to writing other rows, and it must not be one
/// here. Its bounding box is taken from the header of the geometry or, failing
/// that, from the entry that the row has in the R-tree now.
fn read_entries(
    conn: &Connection,
    table: &str,
    geom_column: &str,
    id_column: &str,
) -> Result<Vec<Cell>> {
    let rtree = rtree_name(table, geom_column);
    // Prepared when the first row needs it, which is rare.
    let mut current_entry_stmt: Option<rusqlite::Statement> = None;

    let mut stmt = conn.prepare(&sql_select_id_and_geometry(table, geom_column, id_column))?;
    let mut rows = stmt.query([])?;
    let mut entries = Vec::new();
    while let Some(row) = rows.next()? {
        let id: i64 = row.get(0)?;
        let geometry = row.get_ref(1)?;
        let blob = geometry.as_blob().map_err(|_| {
            rusqlite::Error::InvalidColumnType(1, geom_column.to_string(), geometry.data_type())
        })?;
        let cell = match gpkg_geometry_bounds(blob) {
            Ok(bounds) => bounds
                .map(|bounds| Cell::new(id, bounds.minx, bounds.maxx, bounds.miny, bounds.maxy)),
            Err(error) => match gpkg_geometry_header_extent(blob) {
                GpkgHeaderExtent::Empty => None,
                GpkgHeaderExtent::Envelope {
                    minx,
                    maxx,
                    miny,
                    maxy,
                } => Some(Cell::new(id, minx, maxx, miny, maxy)),
                GpkgHeaderExtent::Unknown => {
                    let stmt = match &mut current_entry_stmt {
                        Some(stmt) => stmt,
                        None => current_entry_stmt
                            .insert(conn.prepare(&sql_select_rtree_entry(&rtree))?),
                    };
                    // The `f32`s of the entry come back as they are stored.
                    let current_entry = stmt
                        .query_row([id], |row| {
                            Ok(Cell::new(
                                id,
                                row.get(0)?,
                                row.get(1)?,
                                row.get(2)?,
                                row.get(3)?,
                            ))
                        })
                        .optional()?;
                    Some(current_entry.ok_or(error)?)
                }
            },
        };
        entries.extend(cell);
    }
    Ok(entries)
}

/// Rebuild the R-tree of a geometry column from the rows of the feature table.
///
/// The R-tree must exist. Run this in a [`WriteTransaction`].
/// It needs about 40 bytes of memory per row.
pub(crate) fn rebuild_rtree(
    conn: &Connection,
    table: &str,
    geom_column: &str,
    id_column: &str,
) -> Result<()> {
    let rtree = rtree_name(table, geom_column);
    match packable_node_size(conn, &rtree)? {
        Some(node_size) => {
            let entries = read_entries(conn, table, geom_column, id_column)?;
            write_packed_rtree(conn, &rtree, node_size, entries)
        }
        // Not an R-tree that this module can build. Let SQLite do it.
        None => {
            conn.execute_batch(&gpkg_rtree_clear_sql(table, geom_column))?;
            conn.execute_batch(&gpkg_rtree_load_sql(table, geom_column, id_column))?;
            Ok(())
        }
    }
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

    // A small pseudo random number generator (xorshift64*), so that the tests
    // don't need a dependency and always run on the same data.
    struct Random(u64);

    impl Random {
        fn next_u64(&mut self) -> u64 {
            self.0 ^= self.0 >> 12;
            self.0 ^= self.0 << 25;
            self.0 ^= self.0 >> 27;
            self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
        }

        /// A value in `[0, 1)`.
        fn next_f64(&mut self) -> f64 {
            (self.next_u64() >> 11) as f64 / (1_u64 << 53) as f64
        }
    }

    type Row = (i64, f64, f64, f64, f64);

    /// Boxes of various sizes in various places, including coordinates that
    /// `f32` cannot represent exactly.
    fn random_boxes(count: usize, seed: u64) -> Vec<Row> {
        let mut random = Random(seed);
        (0..count)
            .map(|i| {
                // Mostly in a 2000 x 1000 area, with some far and tiny ones.
                let scale = match i % 10 {
                    0 => 1e9,
                    1 => 1e-9,
                    _ => 1.0,
                };
                let minx = (random.next_f64() * 2000.0 - 1000.0) * scale;
                let miny = (random.next_f64() * 1000.0 - 500.0) * scale;
                // Every third is a point.
                let (width, height) = match i % 3 {
                    0 => (0.0, 0.0),
                    _ => (
                        random.next_f64() * 10.0 * scale,
                        random.next_f64() * 10.0 * scale,
                    ),
                };
                // The ids are neither dense nor in the order of insertion.
                let id = (i as i64 * 7919) % 1_000_003 + 1;
                (id, minx, minx + width, miny, miny + height)
            })
            .collect()
    }

    fn create_rtree(conn: &Connection, name: &str) {
        conn.execute_batch(&format!(
            "CREATE VIRTUAL TABLE \"{name}\" USING rtree(id, minx, maxx, miny, maxy)"
        ))
        .unwrap();
    }

    /// Fill the R-tree in the way of SQLite, one row at a time.
    fn insert_rows(conn: &Connection, name: &str, rows: &[Row]) {
        let mut stmt = conn
            .prepare(&format!(
                "INSERT INTO \"{name}\" VALUES (?1, ?2, ?3, ?4, ?5)"
            ))
            .unwrap();
        for row in rows {
            stmt.execute(*row).unwrap();
        }
    }

    /// Fill the R-tree in the way of this module.
    fn pack_rows(conn: &Connection, name: &str, rows: &[Row]) {
        let node_size = packable_node_size(conn, name).unwrap().unwrap();
        let entries = rows
            .iter()
            .map(|&(id, minx, maxx, miny, maxy)| Cell::new(id, minx, maxx, miny, maxy))
            .collect();
        write_packed_rtree(conn, name, node_size, entries).unwrap();
    }

    /// All the rows of the R-tree as SQLite returns them.
    fn select_rows(conn: &Connection, name: &str) -> Vec<Row> {
        conn.prepare(&format!("SELECT * FROM \"{name}\" ORDER BY id"))
            .unwrap()
            .query_map([], |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ))
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<Row>>>()
            .unwrap()
    }

    /// The ids of the rows that intersect the window, found through the index.
    fn select_window(conn: &Connection, name: &str, window: [f64; 4]) -> Vec<i64> {
        conn.prepare(&format!(
            "SELECT id FROM \"{name}\"
             WHERE maxx >= ?1 AND minx <= ?2 AND maxy >= ?3 AND miny <= ?4 ORDER BY id"
        ))
        .unwrap()
        .query_map(window, |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<i64>>>()
        .unwrap()
    }

    /// The verdict of SQLite's own integrity check of the R-tree.
    fn rtreecheck(conn: &Connection, name: &str) -> String {
        conn.query_row("SELECT rtreecheck(?1)", [name], |row| row.get(0))
            .unwrap()
    }

    fn depth(conn: &Connection, name: &str) -> u16 {
        let root: Vec<u8> = conn
            .query_row(
                &format!("SELECT data FROM \"{name}_node\" WHERE nodeno = 1"),
                [],
                |row| row.get(0),
            )
            .unwrap();
        u16::from_be_bytes([root[0], root[1]])
    }

    #[test]
    fn packed_rtree_has_the_same_rows_as_one_filled_by_sqlite() {
        let conn = Connection::open_in_memory().unwrap();
        // Around the sizes at which the tree gets another level: a node has
        // 51 cells at most.
        for count in [0, 1, 2, 50, 51, 52, 103, 2601, 2602, 20_000] {
            let rows = random_boxes(count, 0x1234_5678 + count as u64);

            let by_sqlite = format!("by_sqlite_{count}");
            create_rtree(&conn, &by_sqlite);
            insert_rows(&conn, &by_sqlite, &rows);

            let packed = format!("packed_{count}");
            create_rtree(&conn, &packed);
            pack_rows(&conn, &packed, &rows);

            assert_eq!(rtreecheck(&conn, &packed), "ok", "{count} rows");
            // Equal bit for bit, i.e. rounded to f32 in the same way.
            assert_eq!(
                select_rows(&conn, &packed),
                select_rows(&conn, &by_sqlite),
                "{count} rows"
            );
        }
    }

    #[test]
    fn packed_rtree_answers_window_queries() {
        let conn = Connection::open_in_memory().unwrap();
        let rows = random_boxes(20_000, 42);
        create_rtree(&conn, "by_sqlite");
        insert_rows(&conn, "by_sqlite", &rows);
        create_rtree(&conn, "packed");
        pack_rows(&conn, "packed", &rows);

        let mut random = Random(7);
        let mut found = 0;
        for _ in 0..200 {
            let minx = random.next_f64() * 2000.0 - 1000.0;
            let miny = random.next_f64() * 1000.0 - 500.0;
            let window = [
                minx,
                minx + random.next_f64() * 100.0,
                miny,
                miny + random.next_f64() * 100.0,
            ];
            let ids = select_window(&conn, "packed", window);
            assert_eq!(ids, select_window(&conn, "by_sqlite", window));
            found += ids.len();
        }
        // The windows are not all empty.
        assert!(found > 1000, "{found}");
    }

    #[test]
    fn packed_rtree_depth_follows_the_number_of_rows() {
        let conn = Connection::open_in_memory().unwrap();
        // 51 cells fit in a node, and 46 (9/10) are packed in one.
        for (count, expected_depth) in [(0, 0), (51, 0), (52, 1), (46 * 51, 1), (46 * 51 + 1, 2)] {
            let name = format!("packed_{count}");
            create_rtree(&conn, &name);
            pack_rows(&conn, &name, &random_boxes(count, 1));
            assert_eq!(depth(&conn, &name), expected_depth, "{count} rows");
            assert_eq!(rtreecheck(&conn, &name), "ok", "{count} rows");
        }
    }

    #[test]
    fn packed_rtree_can_be_modified_by_sqlite() {
        let conn = Connection::open_in_memory().unwrap();
        let rows = random_boxes(5000, 99);
        let (packed_rows, inserted_rows) = rows.split_at(3000);

        create_rtree(&conn, "by_sqlite");
        insert_rows(&conn, "by_sqlite", &rows);
        create_rtree(&conn, "packed");
        pack_rows(&conn, "packed", packed_rows);

        // Insertions split the packed nodes.
        insert_rows(&conn, "packed", inserted_rows);
        assert_eq!(rtreecheck(&conn, "packed"), "ok");
        assert_eq!(
            select_rows(&conn, "packed"),
            select_rows(&conn, "by_sqlite")
        );

        // Deletions empty nodes and make the tree shallower.
        for name in ["packed", "by_sqlite"] {
            conn.execute(&format!("DELETE FROM \"{name}\" WHERE id % 50 != 0"), [])
                .unwrap();
            conn.execute(
                &format!("UPDATE \"{name}\" SET maxx = maxx + 1 WHERE id % 100 = 0"),
                [],
            )
            .unwrap();
        }
        assert_eq!(rtreecheck(&conn, "packed"), "ok");
        let remaining = select_rows(&conn, "packed");
        assert_eq!(remaining, select_rows(&conn, "by_sqlite"));
        assert!(!remaining.is_empty());
    }

    #[test]
    fn rtree_can_be_packed_again_on_the_same_connection() {
        let conn = Connection::open_in_memory().unwrap();
        let rows = random_boxes(3000, 5);
        create_rtree(&conn, "packed");

        // In one transaction, with the R*Tree module having used the R-tree
        // right before and using it right after.
        conn.execute_batch("BEGIN").unwrap();
        insert_rows(&conn, "packed", &rows);
        assert_eq!(select_rows(&conn, "packed").len(), 3000);

        pack_rows(&conn, "packed", &rows[..100]);
        assert_eq!(select_rows(&conn, "packed").len(), 100);
        insert_rows(&conn, "packed", &rows[100..200]);

        pack_rows(&conn, "packed", &rows);
        assert_eq!(select_rows(&conn, "packed").len(), 3000);
        conn.execute_batch("COMMIT").unwrap();

        create_rtree(&conn, "by_sqlite");
        insert_rows(&conn, "by_sqlite", &rows);
        assert_eq!(rtreecheck(&conn, "packed"), "ok");
        assert_eq!(
            select_rows(&conn, "packed"),
            select_rows(&conn, "by_sqlite")
        );

        // And down to nothing.
        pack_rows(&conn, "packed", &[]);
        assert_eq!(rtreecheck(&conn, "packed"), "ok");
        assert!(select_rows(&conn, "packed").is_empty());
    }

    #[test]
    fn packed_rtree_follows_the_page_size() {
        // The size of a node depends on the page size of the database:
        // 448 bytes (18 cells) for 512, 960 (39 cells) for 1024, and 1228
        // (51 cells, the maximum) for 4096 and above.
        for (page_size, expected_node_size) in
            [(512, 448), (1024, 960), (4096, 1228), (65536, 1228)]
        {
            let conn = Connection::open_in_memory().unwrap();
            conn.execute_batch(&format!("PRAGMA page_size = {page_size}"))
                .unwrap();
            create_rtree(&conn, "packed");
            assert_eq!(
                packable_node_size(&conn, "packed").unwrap(),
                Some(expected_node_size),
                "page size {page_size}"
            );

            let rows = random_boxes(3000, page_size);
            pack_rows(&conn, "packed", &rows);
            create_rtree(&conn, "by_sqlite");
            insert_rows(&conn, "by_sqlite", &rows);

            assert_eq!(rtreecheck(&conn, "packed"), "ok", "page size {page_size}");
            assert_eq!(
                select_rows(&conn, "packed"),
                select_rows(&conn, "by_sqlite"),
                "page size {page_size}"
            );
        }
    }

    #[test]
    fn packed_rtree_stores_non_finite_coordinates_like_sqlite() {
        let conn = Connection::open_in_memory().unwrap();
        let rows = vec![
            (1, f64::NAN, 1.0, f64::NAN, 2.0),
            (2, f64::NEG_INFINITY, f64::INFINITY, -1.0, 1.0),
            (3, -1e300, 1e300, -1e-300, 1e-300),
            (
                4,
                f64::MIN_POSITIVE,
                f64::MAX,
                -f64::MAX,
                -f64::MIN_POSITIVE,
            ),
            (5, 0.1, 0.1, -0.1, -0.1),
        ];
        create_rtree(&conn, "by_sqlite");
        insert_rows(&conn, "by_sqlite", &rows);
        create_rtree(&conn, "packed");
        pack_rows(&conn, "packed", &rows);

        assert_eq!(rtreecheck(&conn, "packed"), "ok");
        assert_eq!(
            select_rows(&conn, "packed"),
            select_rows(&conn, "by_sqlite")
        );
    }

    #[test]
    fn only_the_rtree_of_the_spec_is_packable() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE VIRTUAL TABLE spec USING rtree(id, minx, maxx, miny, maxy);
             CREATE VIRTUAL TABLE integer USING rtree_i32(id, minx, maxx, miny, maxy);
             CREATE VIRTUAL TABLE auxiliary USING rtree(id, minx, maxx, miny, maxy, +name);
             CREATE VIRTUAL TABLE three_d USING rtree(id, minx, maxx, miny, maxy, minz, maxz);
             CREATE TABLE not_rtree (id, minx REAL, maxx REAL, miny REAL, maxy REAL);",
        )
        .unwrap();

        assert_eq!(packable_node_size(&conn, "spec").unwrap(), Some(1228));
        for name in ["integer", "auxiliary", "three_d", "missing"] {
            assert_eq!(packable_node_size(&conn, name).unwrap(), None, "{name}");
        }
        // It has the columns of an R-tree, but no shadow tables.
        assert!(packable_node_size(&conn, "not_rtree").is_err());
    }

    #[test]
    fn rebuild_rtree_falls_back_to_sql_for_other_rtrees() -> Result<()> {
        use crate::gpkg::wkb_to_gpkg_geometry;
        use geo_types::Point;

        let conn = Connection::open_in_memory()?;
        crate::register_spatial_functions(&conn)?;
        // An R-tree of integers is not the one of the GeoPackage spec.
        conn.execute_batch(
            "CREATE TABLE t (fid INTEGER PRIMARY KEY, geom BLOB);
             CREATE VIRTUAL TABLE rtree_t_geom USING rtree_i32(id, minx, maxx, miny, maxy);
             INSERT INTO rtree_t_geom VALUES (99, 0, 0, 0, 0);",
        )?;
        assert_eq!(packable_node_size(&conn, "rtree_t_geom")?, None);

        for (fid, x, y) in [(1, 10.0, 20.0), (2, -30.0, 40.0)] {
            let mut wkb = Vec::new();
            wkb::writer::write_geometry(&mut wkb, &Point::new(x, y), &Default::default())?;
            let blob = wkb_to_gpkg_geometry(wkb::reader::Wkb::try_new(&wkb)?, 4326)?;
            conn.execute("INSERT INTO t VALUES (?1, ?2)", (fid, blob))?;
        }
        conn.execute("INSERT INTO t VALUES (3, NULL)", [])?;

        rebuild_rtree(&conn, "t", "geom", "fid")?;

        assert_eq!(rtreecheck(&conn, "rtree_t_geom"), "ok");
        assert_eq!(
            select_rows(&conn, "rtree_t_geom"),
            [(1, 10.0, 10.0, 20.0, 20.0), (2, -30.0, -30.0, 40.0, 40.0)]
        );
        Ok(())
    }

    #[test]
    fn nodes_are_filled_evenly() {
        for count in [52, 100, 1000, 12_345] {
            let mut cells: Vec<Cell> = random_boxes(count, 3)
                .into_iter()
                .map(|(id, minx, maxx, miny, maxy)| Cell::new(id, minx, maxx, miny, maxy))
                .collect();
            let node_sizes = sort_into_nodes(&mut cells, 51);

            assert_eq!(node_sizes.iter().sum::<usize>(), count);
            let min = *node_sizes.iter().min().unwrap();
            let max = *node_sizes.iter().max().unwrap();
            assert!(max <= 46, "{count} rows: {max}");
            assert!(max - min <= 1, "{count} rows: {min}..{max}");
        }
    }

    #[test]
    fn hilbert_curve_visits_every_cell_through_neighbors() {
        // A coarse grid of 64 x 64 cells: the upper 6 of the 16 bits.
        const SIDE: u32 = 64;
        const STEP: u32 = HILBERT_GRID_SIZE / SIDE;
        let mut visited: Vec<(u32, u32, u32)> = (0..SIDE * SIDE)
            .map(|i| (i % SIDE, i / SIDE))
            .map(|(x, y)| (hilbert_index(x * STEP, y * STEP) / (STEP * STEP), x, y))
            .collect();
        visited.sort();

        for (expected_index, &(index, _, _)) in visited.iter().enumerate() {
            assert_eq!(index as usize, expected_index);
        }
        for pair in visited.windows(2) {
            let (_, x0, y0) = pair[0];
            let (_, x1, y1) = pair[1];
            assert_eq!(x0.abs_diff(x1) + y0.abs_diff(y1), 1, "{pair:?}");
        }
        // The ends of the curve.
        assert_eq!(hilbert_index(0, 0), 0);
        assert_eq!(hilbert_index(HILBERT_GRID_SIZE - 1, 0), u32::MAX);
    }

    #[test]
    fn sort_along_hilbert_curve_keeps_the_cells() {
        for count in [2, 3, 100, 5000] {
            let mut cells: Vec<Cell> = random_boxes(count, 11)
                .into_iter()
                .map(|(id, minx, maxx, miny, maxy)| Cell::new(id, minx, maxx, miny, maxy))
                .collect();
            let mut expected = cells.clone();
            sort_along_hilbert_curve(&mut cells);

            let by_id = |a: &Cell, b: &Cell| a.id.cmp(&b.id);
            let mut sorted = cells.clone();
            sorted.sort_by(by_id);
            expected.sort_by(by_id);
            assert_eq!(sorted, expected, "{count} cells");

            // The same cells in another order make the same sequence.
            let mut reversed = expected.clone();
            reversed.reverse();
            sort_along_hilbert_curve(&mut reversed);
            assert_eq!(reversed, cells, "{count} cells");
        }
    }

    #[test]
    fn packed_nodes_are_compact_despite_an_outlier() {
        // 10,000 points on a 100 x 100 grid, in a scattered order, and one
        // point very far away.
        let mut rows: Vec<Row> = (0..10_000_i64)
            .map(|i| (i * 7919 % 10_007, i))
            .map(|(scattered, i)| (scattered, (i % 100) as f64, (i / 100) as f64))
            .map(|(id, x, y)| (id + 1, x, x, y, y))
            .collect();
        rows.push((20_000, 1e30, 1e30, -1e30, -1e30));

        let mut cells: Vec<Cell> = rows
            .iter()
            .map(|&(id, minx, maxx, miny, maxy)| Cell::new(id, minx, maxx, miny, maxy))
            .collect();
        let node_sizes = sort_into_nodes(&mut cells, 51);

        // A node of 46 points of the grid covers about 46 of its 10,000 unit
        // squares if it is compact. Without the sorting, it would cover
        // nearly all of them.
        let mut start = 0;
        let mut large_nodes = 0;
        for &size in &node_sizes {
            let node = Cell::enclosing(0, &cells[start..start + size]);
            start += size;
            let area = f64::from(node.maxx - node.minx) * f64::from(node.maxy - node.miny);
            if area > 200.0 {
                large_nodes += 1;
            }
        }
        // Only the node of the outlier.
        assert_eq!(large_nodes, 1, "of {} nodes", node_sizes.len());
    }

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

    /// A GeoPackage geometry of a CIRCULARSTRING, which the `wkb` crate can't
    /// read, with the given envelope in its header.
    fn circular_string(envelope: Option<[f64; 4]>, is_empty: bool) -> Vec<u8> {
        let mut flags = 0b0000_0001; // little endian
        if envelope.is_some() {
            flags |= 0b0000_0010;
        }
        if is_empty {
            flags |= 0b0001_0000;
        }
        let mut blob = vec![b'G', b'P', 0, flags];
        blob.extend_from_slice(&4326_u32.to_le_bytes());
        for value in envelope.into_iter().flatten() {
            blob.extend_from_slice(&value.to_le_bytes());
        }
        // CIRCULARSTRING (0 0, 1 1, 2 0), or CIRCULARSTRING EMPTY
        let coords: &[f64] = if is_empty {
            &[]
        } else {
            &[0.0, 0.0, 1.0, 1.0, 2.0, 0.0]
        };
        blob.push(1);
        blob.extend_from_slice(&8_u32.to_le_bytes());
        blob.extend_from_slice(&(coords.len() as u32 / 2).to_le_bytes());
        for value in coords {
            blob.extend_from_slice(&value.to_le_bytes());
        }
        blob
    }

    /// A feature table and its R-tree, without triggers: the rows are as if
    /// another tool had written them.
    fn create_table_with_rtree(conn: &Connection) {
        conn.execute_batch("CREATE TABLE t (fid INTEGER PRIMARY KEY, geom BLOB)")
            .unwrap();
        create_rtree(conn, "rtree_t_geom");
    }

    #[test]
    fn rebuild_rtree_indexes_geometries_that_cannot_be_read() -> Result<()> {
        let conn = Connection::open_in_memory()?;
        create_table_with_rtree(&conn);
        assert!(crate::sql_functions::gpkg_geometry_bounds(&circular_string(None, false)).is_err());

        let mut insert = conn.prepare("INSERT INTO t VALUES (?1, ?2)")?;
        // By the envelope in the header, whether the R-tree has the row or not.
        insert.execute((1, circular_string(Some([0.1, 2.1, 0.2, 1.2]), false)))?;
        insert.execute((2, circular_string(Some([10.0, 12.0, 20.0, 21.0]), false)))?;
        // By what the R-tree has for the row, if there is no envelope.
        insert.execute((3, circular_string(None, false)))?;
        // Not at all if the geometry is empty.
        insert.execute((4, circular_string(None, true)))?;
        insert.execute((5, circular_string(Some([f64::NAN; 4]), true)))?;
        // A geometry that can be read is indexed as ever.
        let mut wkb = Vec::new();
        let point = geo_types::Point::new(5.5, 6.5);
        wkb::writer::write_geometry(&mut wkb, &point, &Default::default())?;
        let point = crate::gpkg::wkb_to_gpkg_geometry(wkb::reader::Wkb::try_new(&wkb)?, 4326)?;
        insert.execute((6, point))?;
        drop(insert);
        let entries_of_other_tool = [
            (2, -1.0, 1.0, -1.0, 1.0), // outdated
            (3, 0.1, 2.1, 0.2, 1.2),
            (4, 9.0, 9.0, 9.0, 9.0), // outdated
            (7, 9.0, 9.0, 9.0, 9.0), // of a row that is gone
        ];
        insert_rows(&conn, "rtree_t_geom", &entries_of_other_tool);
        let stored_entry_of_3 = select_rows(&conn, "rtree_t_geom")[1];

        // What SQLite stores for the envelopes and the point.
        create_rtree(&conn, "expected");
        let envelopes = [
            (1, 0.1, 2.1, 0.2, 1.2),
            (2, 10.0, 12.0, 20.0, 21.0),
            (6, 5.5, 5.5, 6.5, 6.5),
        ];
        insert_rows(&conn, "expected", &envelopes);
        let expected = select_rows(&conn, "expected");

        for _ in 0..2 {
            rebuild_rtree(&conn, "t", "geom", "fid")?;

            assert_eq!(rtreecheck(&conn, "rtree_t_geom"), "ok");
            let rows = select_rows(&conn, "rtree_t_geom");
            let ids: Vec<i64> = rows.iter().map(|row| row.0).collect();
            assert_eq!(ids, [1, 2, 3, 6]);
            assert_eq!([rows[0], rows[1], rows[3]], expected[..]);
            // Kept as it is, also by the second rebuild.
            assert_eq!(rows[2], stored_entry_of_3);
        }

        // The R-tree is still one that SQLite can use and modify.
        conn.execute("DELETE FROM rtree_t_geom WHERE id = 3", [])?;
        assert_eq!(rtreecheck(&conn, "rtree_t_geom"), "ok");
        assert_eq!(select_rows(&conn, "rtree_t_geom").len(), 3);

        Ok(())
    }

    #[test]
    fn rebuild_rtree_fails_if_nothing_tells_the_bounding_box() {
        let conn = Connection::open_in_memory().unwrap();
        create_table_with_rtree(&conn);
        conn.execute(
            "INSERT INTO t VALUES (1, ?1)",
            [circular_string(None, false)],
        )
        .unwrap();
        // The entry of another row is of no use.
        insert_rows(&conn, "rtree_t_geom", &[(2, 0.0, 1.0, 0.0, 1.0)]);

        let result = rebuild_rtree(&conn, "t", "geom", "fid");
        assert!(
            matches!(result, Err(crate::GpkgError::Wkb(_))),
            "{result:?}"
        );
    }
}
