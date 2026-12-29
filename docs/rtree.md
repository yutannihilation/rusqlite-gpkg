# The R-tree spatial index, and the shortcut that `bulk_write()` takes

`GpkgLayer::bulk_write()` builds the spatial index of a layer several times
faster than inserting the features one by one. It gets there by writing the
index in SQLite's storage format itself, instead of asking SQLite to build it.

This document explains what is built, where SQLite keeps it, how this crate
builds it, and how to judge whether a shortcut of this kind is safe. The code is
in [`src/rtree.rs`](../src/rtree.rs).

1. [What an R-tree is](#1-what-an-r-tree-is)
2. [How SQLite stores an R-tree](#2-how-sqlite-stores-an-r-tree)
3. [How GeoPackage uses it, and why that is slow](#3-how-geopackage-uses-it-and-why-that-is-slow)
4. [The shortcut](#4-the-shortcut)
5. [What the result looks like](#5-what-the-result-looks-like)
6. [What keeps it correct](#6-what-keeps-it-correct)
7. [How to find a shortcut like this](#7-how-to-find-a-shortcut-like-this)

## 1. What an R-tree is

A spatial index answers "which features are in this window?" without looking at
every feature. An R-tree does it with bounding boxes inside bounding boxes:

- Every feature is represented by its bounding box.
- A **leaf node** is a list of features that are close together.
- An **inner node** is a list of nodes that are close together.
- The **root** is the one node at the top.

The bounding box of a node is the smallest box around everything in it.

![An R-tree drawn twice: as nested boxes on a map, and as a tree of nodes](img/rtree-structure.svg)

The same tree is drawn twice. A node does not store its own box. The box is
stored in the parent, in the *cell* that points to the node. A cell is a
bounding box plus an id: the number of a child node, or in a leaf the rowid of a
feature.

All the leaves are at the same depth, and a node holds many cells: up to 4 in
the drawing, up to 51 in a typical GeoPackage. The tree is therefore shallow.
A million features make a tree of four levels.

### Searching

A search starts at the root and follows only the cells whose box overlaps the
query window.

![A query window over the same tree: 5 of the 9 nodes are read](img/rtree-search.svg)

Here the window overlaps the boxes of both A and B, so both are read. Within
them it overlaps only A3 and B1. The features 2 and 17 are the result. The index
knows boxes only, so whoever asks still has to test the real geometries of the
result.

Two things decide how much a search has to read:

- **How full the nodes are.** Fuller nodes mean fewer nodes, and fewer to read
  for a large window.
- **How tight the boxes are.** A3 was read for nothing: its box overlaps the
  window, but none of its features do. The more the boxes of sibling nodes
  overlap each other or cover empty space, the more often this happens.

An R-tree does not prescribe which features go into which node. Any grouping is
a valid tree, and some are better to search than others. That freedom is what
the shortcut below relies on.

## 2. How SQLite stores an R-tree

```sql
CREATE VIRTUAL TABLE rtree_points_geom USING rtree(id, minx, maxx, miny, maxy);
```

This makes a *virtual table*. SQL on a virtual table is not run on stored rows
but handed to code, here the R\*Tree module that is compiled into SQLite (if it
was built with `SQLITE_ENABLE_RTREE`). The module keeps its data in three
ordinary tables that it creates next to the virtual table, the *shadow tables*:

![The three shadow tables, and the bytes of the root node](img/rtree-storage.svg)

- A node is a blob of a fixed size: the page size of the database minus 64, but
  at most 1228 bytes. With the default page size of 4096 that is 1228 bytes,
  which is the 4-byte header and 51 cells of 24 bytes.
- The coordinates are stored as `f32`. The module rounds the minimum down and
  the maximum up, so that the stored box still contains the `f64` box it was
  given.

Because these are ordinary tables, plain SQL can read the index, without the
module:

```rust
use rusqlite::Connection;

/// A bounding box: minx, maxx, miny, maxy.
type Bbox = [f32; 4];

/// Decode `<r>_node.data`: the depth (root only) and the cells.
fn decode_node(data: &[u8]) -> (u16, Vec<(i64, Bbox)>) {
    let depth = u16::from_be_bytes([data[0], data[1]]);
    let count = u16::from_be_bytes([data[2], data[3]]) as usize;
    let cells = data[4..]
        .chunks_exact(24)
        .take(count)
        .map(|cell| {
            let id = i64::from_be_bytes(cell[0..8].try_into().unwrap());
            let bbox = std::array::from_fn(|i| {
                f32::from_be_bytes(cell[8 + 4 * i..12 + 4 * i].try_into().unwrap())
            });
            (id, bbox)
        })
        .collect();
    (depth, cells)
}

/// The rowids of the entries whose box overlaps `window`.
fn search(conn: &Connection, rtree: &str, window: Bbox) -> rusqlite::Result<Vec<i64>> {
    let mut read_node = conn.prepare(&format!(
        r#"SELECT data FROM "{rtree}_node" WHERE nodeno = ?1"#
    ))?;
    let mut read = |nodeno: i64| {
        read_node.query_row([nodeno], |row| Ok(decode_node(row.get_ref(0)?.as_blob()?)))
    };

    let (depth, root_cells) = read(1)?;
    let mut rowids = Vec::new();
    // Nodes still to look at: their cells, and how many levels above the leaves they are.
    let mut todo = vec![(root_cells, depth)];
    while let Some((cells, height)) = todo.pop() {
        for (id, [minx, maxx, miny, maxy]) in cells {
            let overlaps =
                minx <= window[1] && maxx >= window[0] && miny <= window[3] && maxy >= window[2];
            if !overlaps {
                continue;
            }
            if height == 0 {
                rowids.push(id); // a leaf: `id` is the rowid of a feature
            } else {
                todo.push((read(id)?.1, height - 1)); // `id` is a child node
            }
        }
    }
    Ok(rowids)
}
```

This crate does not read the index in this way; queries go through the module.
The snippet is here because it is the whole format in forty lines.

With the module, three SQL functions help to look at a tree:

```sql
SELECT rtreedepth(data) FROM rtree_points_geom_node WHERE nodeno = 1;  -- levels below the root
SELECT nodeno, rtreenode(2, data) FROM rtree_points_geom_node;         -- the cells of each node, as text
SELECT rtreecheck('rtree_points_geom');                                -- 'ok', or what is wrong
```

## 3. How GeoPackage uses it, and why that is slow

The spatial index of a GeoPackage layer is such a virtual table, named
`rtree_<table>_<column>`, plus triggers on the feature table that keep it in
sync: one for inserts, one for deletes, and several for the different kinds of
updates. The triggers call `ST_MinX()` and its siblings, which the application
has to provide; this crate registers them on every connection it opens.

So a single `INSERT` of a feature sets this off:

1. The trigger computes the bounding box of the new geometry and inserts it into
   the virtual table.
2. The module walks down from the root, at each level into the child whose box
   has to grow the least, and adds a cell to the leaf it arrives at.
3. If that leaf is full, the module splits it in two. That adds a cell to the
   parent, which may be full as well, and so on up to the root.
4. Every node that changed is written back to `_node` as a whole blob, and
   `_rowid` and `_parent` are updated.

This is the right algorithm for an index that changes over time. SQLite
implements the R\*-tree, which is designed to keep the boxes tight whatever
order the entries arrive in. But it is the only way in: the module cannot be
handed all the entries at once. Loading a million features means a million
descents.

## 4. The shortcut

![The usual path from an INSERT to the shadow tables, and the path of bulk_write()](img/rtree-shortcut.svg)

`bulk_write()` takes the module out of the build:

1. Start a transaction that takes the write lock at once (`BEGIN IMMEDIATE`), or
   a savepoint if a transaction is already open.
2. Read the `CREATE TRIGGER` statements of the index from `sqlite_master`, and
   drop the triggers.
3. Run the closure. Its inserts, updates and deletes change the feature table
   only. The index is stale meanwhile. If the layer was empty at the start, the
   id and the bounding box of every inserted row are collected on the way.
4. Drop the R-tree and create it anew. Its entries are not read, so damage below
   the root node does not matter. If the root node itself is missing or
   truncated, SQLite cannot open the table to drop it, and the rebuild fails
   with that error.
5. Get the id and the bounding box of every row of the layer, rounded to `f32`
   exactly as SQLite rounds. A row whose geometry is NULL or empty gets no
   entry, as with the triggers. If the boxes collected in step 3 are known to be
   those of all the rows, use them. Otherwise, read every geometry of the layer.
6. Pack the boxes into a tree in memory (see below).
7. Write the tree to the three shadow tables.
8. Create the triggers again from the statements read in step 2.
9. Commit. If anything fails on the way, everything is rolled back: the
   features, the index and the triggers are as they were.

There is one exception to the last step: a closure that ignores a database
error. On some errors, such as a full disk, SQLite rolls back the whole
transaction by itself. If the closure goes on after that, its later writes are
outside the transaction and are committed one by one. `bulk_write()` then
returns `GpkgError::TransactionRolledBack` even if the closure returns `Ok`, but
those later writes stay. So return database errors from the closure instead of
ignoring them.

`rebuild_spatial_index()` is the steps 1, 4, 5, 6, 7 and 9. It always reads
every geometry.

### When the collected boxes are complete

A missing box, or one too many, would make an index that silently returns wrong
results. The closure can do much more than insert: update, delete, roll back a
part of its work, or fire a trigger that does any of these. Instead of watching
for all of them, step 5 checks afterwards that none has happened:

- SQLite counts the rows that are changed on a connection
  (`sqlite3_total_changes64()`), including those that triggers and foreign keys
  change. If the count went up by exactly the number of the collected rows,
  nothing else wrote anything.
- `PRAGMA schema_version` is the same as before the closure, so the table is still
  the same one.
- `SELECT count(*)` gives the number of the collected rows. SQLite doesn't count
  the rows that a rollback to a savepoint or an `ON CONFLICT REPLACE` removes
  as changes, but as nothing else inserted any, one that is gone shows here.

The first check doesn't tell which table was changed, so writing to another
table or layer in the closure also leads to reading the geometries. The result
is the same, only slower.

### Packing a tree from the bottom up

When all the entries are known in advance, a tree can be built from the leaves
up, with no searching and no splitting:

1. Put the entries in an order in which neighbors in the order are neighbors in
   space.
2. Cut the order into runs of equal length. Each run is a leaf node.
3. The bounding box of each leaf becomes an entry of the level above. Repeat
   from step 1 with those entries, until one node holds them all. That node is
   the root.

For step 1 this crate sorts the entries along a Hilbert curve
(Kamel and Faloutsos, 1993). A Hilbert curve visits every cell of a grid once
and only ever steps to an adjacent cell, so cells that are close along the curve
are close in space. Sorting by position on the curve turns "close in two
dimensions" into "close in one".

![Entries ordered along a Hilbert curve over their ranks, and the leaf nodes that the order makes](img/rtree-hilbert-packing.svg)

Three details of this crate's packing:

- **Ranks, not coordinates.** The curve needs a grid. A grid laid over the
  extent of the coordinates breaks down with a single far outlier, such as one
  broken coordinate at `(1e9, 1e9)`: all the other entries fall into one grid
  cell and are not sorted at all. The index is still valid, but in a test
  during development its queries were about 2,400 times slower (the test
  `packed_nodes_are_compact_despite_an_outlier` guards against this). So each entry
  is placed by its rank instead: the entry with the i-th smallest X of n goes
  to column i × 65536 / n, and likewise for Y. An outlier is then just the last
  rank. The price is that ranks stretch dense areas and squeeze sparse ones, so
  a run that is compact on the grid can be long and thin on the map. Section 5
  shows what that costs.
- **Nodes are filled to 9/10.** A run is at most 46 cells where 51 fit, and
  the runs of a level differ in length by at most one. The spare room lets later inserts go
  into a node without splitting it right away.
- **Nodes are numbered from the root down.** The root has to be node 1. Level
  by level below it, the numbers go up, so each shadow table is written in the
  order of its primary key.

## 5. What the result looks like

The same 3,000 points, written into two layers of one file. Both pictures are
drawn from the shadow tables.

![The leaf nodes of the two R-trees over the same 3,000 points](img/rtree-leaves-compared.svg)

The packed tree has fewer, fuller leaves, and their boxes overlap much more.
The R\*-tree spends its effort on exactly that: small boxes with little overlap.

At a larger size the fuller nodes count for more. With a million points on a
map of 100 × 80, in a release build and an in-memory database (so that the cost
of committing each insert is left out):

|                          | One by one | `bulk_write()` |
| ------------------------ | ---------: | -------------: |
| Writing, uniform points  |     10.7 s |          1.7 s |
| Writing, clustered points |     9.8 s |          1.6 s |
| Nodes                    |     29,951 |         22,225 |
| Entries per leaf         |       34.4 |           46.0 |
| Size of the shadow tables |    53.9 MB |        41.7 MB |

The nodes, entries and sizes are those of the uniform points; the clustered
ones differ by less than 1%. Both trees have four levels. Each time is a single
run.

Queries on those two indexes, 2,000 square windows centered on points of the
layer, as `SELECT count(*)` on the virtual table:

| Points    | Side of the window | Rows found | Nodes read, one by one | Nodes read, packed | Time, one by one | Time, packed |
| --------- | -----------------: | ---------: | ---------------------: | -----------------: | ---------------: | -----------: |
| Uniform   |               0.05 |        1.3 |                    4.5 |                5.4 |             9 µs |         8 µs |
| Uniform   |                0.5 |         32 |                    7.5 |                8.1 |            17 µs |        14 µs |
| Uniform   |                  5 |      3,039 |                    117 |                 94 |           412 µs |       305 µs |
| Clustered |               0.05 |        2.2 |                    5.9 |                5.7 |            11 µs |         9 µs |
| Clustered |                0.5 |        119 |                   13.4 |               11.8 |            33 µs |        24 µs |
| Clustered |                  5 |     10,366 |                    355 |                272 |         1,260 µs |       908 µs |

The numbers are averages per query. The node counts come from walking the
shadow tables as in section 2. The times were taken through Python's `sqlite3`
and are the best of five runs on one machine, so read them as a direction, not
as a benchmark.

For the two smaller windows on uniform points the packed tree reads more nodes,
which is the overlap showing. In the other four cases it reads fewer, and in
this run none of the six was slower.

## 6. What keeps it correct

**SQLite accepts any tree of the right structure**, not only the ones its own
algorithm makes. What it requires is what `rtreecheck()` verifies:

- Every node that a cell points to exists, and no node has more cells than fit
  in its blob.
- In every cell the minimum is not above the maximum, and the box is within the
  box of the cell that points to its node.
- `_parent` maps every node but the root to the node that points to it,
  `_rowid` maps every entry to its leaf, and neither table has other rows.

The depth in the root tells the module which level is the leaves, so every leaf
has to be that many levels down. An empty index is a root with no cells.

**The entries are the same, bit for bit.** The packed tree groups the entries
differently, but each entry is the `f32` box that the triggers would have
stored, including SQLite's outward rounding and its handling of NaN. A query
therefore returns the same rows from either tree.

**The module must not be looking.** While a statement on the R-tree is in
progress, the module has nodes in memory. The rebuild must not run then. This
crate never leaves such a statement open.

**It is all one transaction.** The shadow tables are consistent only once all
three are written, so a reader on another connection sees the old index or the
new one, and a failure leaves the old one. This relies on the closure returning
database errors, as explained in section 4.

Three limits remain:

- The module is still needed to create the virtual table and to answer queries.
  This is not a way to use a GeoPackage index with an SQLite built without
  R\*Tree.
- A connection in defensive mode (`SQLITE_DBCONFIG_DEFENSIVE`) refuses writes
  to shadow tables, and the rebuild fails with that error.
- The node format is described in the SQLite documentation and in the comment
  at the top of `rtree.c`, but it is not an interface that SQLite promises. The
  documentation warns that changing the shadow tables can corrupt the index.
  The format is part of the file format of every database with an R-tree, which
  makes a change unlikely, and GDAL's GeoPackage driver writes the shadow
  tables directly as well.

## 7. How to find a shortcut like this

The steps that led here are not specific to R-trees.

1. **Look for a layer that solves a harder problem than yours.** The R\*Tree
   module keeps a tree good under any sequence of single changes. A bulk load
   only needs the final tree.
2. **Find where that layer keeps its state, and whether you can write it.** A
   virtual table sounds opaque, but this one stores everything in three
   ordinary tables, in a format that fits in a paragraph.
3. **Find out what the reader requires, not what the writer usually produces.**
   The source of `rtreecheck()` is the list of requirements. Nothing in it says
   that the tree has to come from the R\*-tree algorithm, and that gap is the
   room for the shortcut.
4. **Match what can be observed exactly.** Rounding a little differently would
   have given a working index with entries that differ from the ones the
   triggers write. Copying `rtreeValueDown()` and `rtreeValueUp()` makes the
   two paths indistinguishable by their entries.
5. **Test against the original, not against your reading of it.** The tests in
   `src/rtree.rs` fill one R-tree through SQLite and one with the packer from
   the same rows and compare them, run `rtreecheck()` on the packed tree,
   compare window queries, and then let SQLite insert into and delete from the
   packed tree and check it again.
6. **Make the switch atomic**, so that a failure leaves the old state and not a
   broken file.
7. **Write down what you now depend on.** Here: a storage format that is
   documented but not promised, and the rule that the module must not be
   reading during the rebuild.

## References

- [The SQLite R\*Tree Module](https://sqlite.org/rtree.html), in particular the
  sections on the shadow tables and on `rtreecheck()`
- [`ext/rtree/rtree.c`](https://github.com/sqlite/sqlite/blob/master/ext/rtree/rtree.c)
  of SQLite; the comment at the top describes the node format
- [GeoPackage: RTree Spatial Indexes extension](https://www.geopackage.org/spec/#extension_rtree)
- A. Guttman, "R-trees: A Dynamic Index Structure for Spatial Searching" (1984)
- N. Beckmann, H.-P. Kriegel, R. Schneider and B. Seeger, "The R\*-tree: An
  Efficient and Robust Access Method for Points and Rectangles" (1990)
- I. Kamel and C. Faloutsos, "On Packing R-trees" (1993)
- [`sqlite_rtree_bulk_load`](https://github.com/OSGeo/gdal/tree/master/ogr/ogrsf_frmts/sqlite/sqlite_rtree_bulk_load)
  of GDAL, which also writes the shadow tables directly
