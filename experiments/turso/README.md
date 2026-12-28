# GeoPackage on Turso: spike and plan

This directory records an experiment and a plan. Nothing here is part of the
`rusqlite-gpkg` crate, and the implementation is meant to live in a **separate
repository**. The document is written so that a later session can start that
work without the conversation that led to it.

- [The question](#the-question)
- [The idea](#the-idea)
- [What the spike showed](#what-the-spike-showed)
- [How to run the spike](#how-to-run-the-spike)
- [Plan](#plan)
- [Reference: the file format the patcher touches](#reference-the-file-format-the-patcher-touches)
- [Reference: the R-tree on disk](#reference-the-r-tree-on-disk)
- [Open questions](#open-questions)
- [Risks](#risks)

## The question

[Turso](https://github.com/tursodatabase/turso) is a rewrite of SQLite in Rust.
Can a GeoPackage be read and written with it instead of with SQLite (rusqlite)?

The obstacle is the spatial index. A GeoPackage indexes a geometry column with
SQLite's R-tree module, a virtual table named `rtree_<table>_<column>`, and
seven triggers on the feature table that keep it in sync. Turso has no `rtree`
module, no way to register one through the SQLite C API, and no
`PRAGMA writable_schema`. The triggers call `ST_MinX()`, `ST_IsEmpty()` etc.,
which the application must provide.

## The idea

The spatial index is optional while a file is being worked on. It only has to be
there, and be correct, in the file that is handed to other software.

1. **Import.** Before Turso opens the file, take the R-tree out of the schema.
2. **Serve.** Turso reads and writes the features. Spatial queries use an index
   of our own.
3. **Export.** Write the R-tree and its triggers back, so that the result is a
   normal GeoPackage.

Turso cannot do the first and the last step, because both touch the one row of
`sqlite_master` that declares the virtual table. So that row is edited in the
file directly, **without any SQL engine**:

- A virtual table's row has `rootpage = 0`. So has a view's.
- On import, the row `CREATE VIRTUAL TABLE "rtree_t_geom" USING rtree(...)` is
  rewritten in place as `CREATE VIEW "rtree_t_geom" AS SELECT 1`. Turso then
  sees a schema it understands, and drops the view with `DROP VIEW`.
- On export, Turso creates a view of that name whose SQL is long enough, and the
  row is rewritten in place as the virtual table.

The new row is never larger than the old one. That is the point of the trick:
the row is replaced inside its leaf page, no cell moves to another page, the
b-tree keeps its shape, and no page is allocated or freed. Deleting or inserting
a row by hand would need b-tree rebalancing, page splits and freelist handling.

Everything else is ordinary SQL that Turso runs: the three shadow tables of an
R-tree (`_node`, `_parent`, `_rowid`) are plain tables, and the triggers are
plain triggers.

### The role of the triggers

The triggers are not used while the file is served. They are dropped at import,
the serving index is maintained in Rust, and the R-tree is generated directly
into the shadow tables at export, as `src/rtree.rs` of this repository does.

They are still **written at export**, for the software that edits the file
afterwards. The GeoPackage R-tree extension defines the seven triggers as part
of the index, and QGIS, GDAL etc. rely on them to keep the R-tree in step when
they add, change or delete a feature. A file without them reads fine, and its
index goes stale on the first edit by other software. Writing them costs
nothing: Turso creates them with plain `CREATE TRIGGER`.

## What the spike showed

Run on 2026-12-28 with `pyturso` 0.8.4 (Turso's Python binding, which reports
SQLite 3.50.4) and Python's `sqlite3` module (SQLite 3.55.0) as the checker, on
`src/test/test_generated.gpkg` of this repository (three layers, each with an
R-tree; 68 rows in `sqlite_master`, spread over several leaf pages; page size
4096; rollback journal mode).

### Without the patch, Turso loads only part of the schema (`probe.py`)

Turso opens the untouched file **without an error**, but stops loading the
schema at the first R-tree row. Everything after that row in `sqlite_master` is
invisible, although `SELECT count(*) FROM sqlite_master` still returns 68:

| Statement | Result |
|---|---|
| `SELECT * FROM points` (declared before the first R-tree) | works |
| `SELECT * FROM rtree_points_geom` | `no such table` |
| `SELECT * FROM rtree_points_geom_node` (a plain table) | `no such table` |
| `DROP TRIGGER rtree_points_geom_delete` | `no such trigger` |
| `SELECT count(*) FROM lines` (a layer declared after the R-tree) | `no such table` |
| `DELETE FROM points ...`, `CREATE TABLE zzz(a)` | **work** |

So a write goes through with the R-tree triggers silently not firing, which
leaves the index stale. This does not happen in the design below, where the
patcher always runs before Turso opens a file; it is the reason for that order,
and for an API that does not hand out a connection to an unpatched file. Two issues of
tursodatabase/turso are about this (only their titles were read): #9282,
closed, "A SQLite file with an FTS or R-Tree table loads only part of the
schema, and writes then corrupt its indexes", and #10033, open, "a file with a
virtual table of an unknown module refuses every statement; SQLite refuses only
that table". The behaviour differs between versions, so test the version in use.

Turso's own `PRAGMA integrity_check` reported `Page N: never used` for many
pages of this file, while SQLite's said `ok`. Do not rely on Turso's check.

### With the patch, the round trip works (`roundtrip.py`)

| Step | Result |
|---|---|
| Rewrite the 3 R-tree rows as views, by hand | SQLite: `integrity_check` = `ok` |
| Turso opens the file | sees all 68 rows, all 3 layers, the 21 R-tree triggers |
| Turso reads `rtree_points_geom_node` | the blobs decode to the bounding box of every feature |
| Turso: `DROP TRIGGER` x 21, `DROP VIEW` x 3 | work |
| Turso: `INSERT` and `DELETE` on `points` | work; the feature-count triggers of `gpkg_ogr_contents` fire correctly |
| Turso: `DROP TABLE` and `CREATE TABLE` of the 3 shadow tables of `points`, insert one packed node | work |
| Turso: `CREATE VIEW` placeholders, `CREATE TRIGGER` x 21 with the original SQL | work, although `ST_MinX` etc. are not registered and the target is a view at that moment |
| Turso: `PRAGMA wal_checkpoint(truncate)`, close | the `-wal` file is 0 bytes |
| Rewrite the 3 views as R-tree rows, set the header back to rollback journal mode, by hand | |
| SQLite: `integrity_check`, `foreign_key_check` | `ok`, no rows |
| SQLite: `rtreecheck()` on the 3 R-trees | `ok` (one rebuilt, two kept as they were) |
| SQLite: window query on the rebuilt R-tree | finds the feature Turso inserted |
| SQLite: `INSERT` and `DELETE` on `points` | the triggers fire, the R-tree follows, `rtreecheck()` = `ok` |
| `cargo run --features wkt --bin read_gpkg` of this crate | reads the file |

### Things learned on the way

- **Turso normalizes the SQL of a view.** `CREATE VIEW v AS SELECT 1 /*xxxx*/`
  is stored without the comment, so a comment cannot pad the placeholder. A
  string literal can: `CREATE VIEW v AS SELECT 'xxxx...'`.
- **Turso switches the file to WAL when it opens it** (bytes 18 and 19 of the
  header become 2). It has no rollback journal mode.
- **Turso accepts a trigger whose body it cannot resolve**: unknown functions
  and a target that is a view. Nothing has to be written by hand except the
  virtual table's row.

### What the spike did not cover

- The sample is tiny. Every R-tree is one node, and no row of `sqlite_master`
  has overflow pages. A multi-level R-tree was not written through Turso.
- The Python binding was used, not the Rust crate (`turso` on crates.io,
  0.9.0-pre.10 at the time). The core is the same; the Rust API was not tried.
- GDAL (`ogrinfo`) did not check the output; it was not available.
- Crash safety, a file that arrives in WAL mode with a `-wal` file, a file with
  a page size other than 4096, and concurrent connections were not tried.
- No measurement of speed.

## How to run the spike

```bash
cd experiments/turso
python3 -m venv venv
./venv/bin/pip install pyturso==0.8.4
./venv/bin/python probe.py
./venv/bin/python roundtrip.py
```

Both scripts copy `src/test/test_generated.gpkg` to a temporary directory and
never write to the original.

| File | Content |
|---|---|
| `schema_patch.py` | The patcher: reads `sqlite_master` from the bytes of the file and replaces one row in place. No SQL engine. |
| `roundtrip.py` | Import, serve, export, verify. |
| `probe.py` | What Turso does with an unpatched file. |

## Plan

A new crate in its own repository. Working name below: `turso-gpkg`.

### Scope

- Open an existing GeoPackage, or create one, and read and write feature layers
  with Turso as the only SQL engine at run time.
- Answer bounding-box queries while the file is open.
- Export a file that SQLite, GDAL and QGIS accept, with R-trees and triggers.
- Out of scope at first: tiles, attribute tables, Arrow, Wasm. They do not
  depend on the R-tree, so they are a matter of porting, not of design.

### Components

```
+--------------------+     +---------------------------+     +------------------+
| schema patcher     |     | layer API on Turso        |     | R-tree builder   |
| (bytes of the file)|     | (features, serving index) |     | (shadow tables)  |
+--------------------+     +---------------------------+     +------------------+
   import / export            while the file is open            at export
```

**1. Schema patcher.** A port of `schema_patch.py` to Rust, with no dependency
on a SQL engine. It should be a module that can be tested alone.

- Input: a path (or a `Read + Write + Seek`). It reads page 1 and the pages of
  the `sqlite_master` b-tree only, and writes back one leaf page per row plus
  the 100-byte header.
- `rows()` yields `(type, name, tbl_name, rootpage, sql)`.
- `replace(name, new_type, new_sql)` requires `rootpage = 0` and
  `new record <= old record`.
- It must **refuse** instead of guessing: a `-wal` file that is not empty, a
  `-journal` file (a hot journal), a text encoding other than UTF-8, a target
  row with overflow pages, a virtual table of a module other than `rtree`
  (FTS etc.), a leaf page it cannot parse.
- It must write safely: the page and the header are two writes, and a crash
  between them must not lose the file. Either work on a copy and rename, or
  write the leaf page first and the header last (the header only carries
  counters, see the reference below) and `fsync`.

**2. Import.** `open(path)`:

1. Run the patcher: every `USING rtree` row becomes a view. Remember the
   original SQL of each row.
2. Open with Turso.
3. In one transaction: drop the R-tree triggers (every trigger named
   `rtree_<table>_<column>_*`; older files have other sets than the current
   seven), drop the views, and record each R-tree in a bookkeeping table (see
   below). The SQL of the triggers is not kept: they are generated at export.
4. Build the serving index for each layer from the leaf nodes of `_node`, which
   hold `(id, minx, maxx, miny, maxy)` of every feature. No geometry is decoded.
   A layer without an R-tree needs a scan of the envelopes in the GeoPackage
   blob headers, or of the geometries when the header has no envelope.

The shadow tables stay in the file as plain tables. They are the index data, and
when a layer is not modified they are written back as they are.

**Bookkeeping table.** Something like
`_turso_gpkg_rtree(rtree_name, table_name, column_name, create_sql, dirty)`.
It makes the state survive a restart: a file that was imported and not yet
exported can be opened again and exported later. It also marks the file as
"imported", so that `open()` knows not to patch it twice. Drop it at export.
An imported file is not a valid GeoPackage while this table exists: the
`gpkg_extensions` rows of `gpkg_rtree_index` promise an R-tree that is not
there. That is acceptable for a working file, but must be documented, and the
API should make "exported" and "working" files hard to confuse (for example a
different file extension for the working file).

**3. Serving index.** The crate maintains it in Rust in the insert, update and
delete paths, not with triggers. No R-tree trigger exists in the file while it
is served, so the `ST_*` SQL functions are never needed in Turso. Options, in the order to try them:

- *In-memory R-tree* (for example the `rstar` crate), built at open. Simple and
  fast, costs memory in proportion to the number of features, and must be
  rebuilt at every open (cheap when it comes from `_node`).
- *A plain bounds table* `(id INTEGER PRIMARY KEY, minx, maxx, miny, maxy)`
  kept in the file. It is durable, serves as the input of the R-tree build at
  export, and is the source for the in-memory tree after a restart. It can be
  the old `_rowid` + `_node` data converted once, or the bookkeeping for
  modified layers only.
- *A space-filling-curve column* (Hilbert or quadkey of the centre of the box)
  with an ordinary B-tree index, if the index must work without loading
  everything into memory. More work, and boxes that span cells need care.

Mark a layer `dirty` on its first write.

**4. Export.** `export()`:

1. For each dirty layer: `DROP TABLE` and `CREATE TABLE` the three shadow
   tables (or delete their rows), and write a packed R-tree into them. This is
   the bulk build of `src/rtree.rs` of this repository, which already writes the
   shadow tables with plain `INSERT`s and can be ported with little change. See
   also `docs/rtree.md`. A layer that is not dirty keeps its shadow tables.
2. For each R-tree: `CREATE VIEW "<name>" AS SELECT '<padding>'`, where the
   padding makes the row at least as long as the virtual table's row
   (`roundtrip.py` pads with the length of the SQL plus 20).
3. Create the seven triggers per R-tree (`_insert`, `_update2`, `_update4`,
   `_update5`, `_update6`, `_update7`, `_delete`), generated from the templates
   of the GeoPackage specification, for imported and for new layers alike. The
   templates are in `src/ogc_sql.rs` of this repository. Turso accepts them
   although `ST_MinX()` etc. are not registered and the target is a view at
   that moment. They never fire in Turso: nothing writes to the feature table
   between this step and the end of the export.
4. Drop the bookkeeping table. Commit. `PRAGMA wal_checkpoint(truncate)`. Close
   every connection.
5. Check that the `-wal` file is absent or empty, then run the patcher: every
   placeholder view becomes the virtual table, and bytes 18 and 19 of the header
   are set to 1 (rollback journal mode). Remove the empty `-wal` and `-shm`.

A new layer created through this crate follows the same path: it never has an
R-tree until export.

**5. Verification.** Keep SQLite (rusqlite, `bundled`) as a **dev-dependency
only**. Every test that exports a file should run, with SQLite:

- `PRAGMA integrity_check` and `PRAGMA foreign_key_check`,
- `SELECT rtreecheck('<rtree>')` for every R-tree,
- a comparison of an R-tree window query with a brute-force scan,
- an `INSERT`, an `UPDATE` and a `DELETE` on the feature table with the `ST_*`
  functions registered (`register_spatial_functions()` of this crate), then
  `rtreecheck()` again, to prove that the triggers work.

If GDAL is available in CI, add `ogrinfo -al -so` and a spatial filter.

### Milestones

1. **Patcher in Rust**, with tests against files written by SQLite: page sizes
   512 to 65536, reserved bytes per page, `sqlite_master` of one page and of
   many, the row on page 1 and on another page, the refusals listed above.
   Property test: patch to a view and back, and the file is byte-identical
   except for the counters.
2. **Round trip in Rust** with the `turso` crate: the steps of `roundtrip.py`,
   on the sample file and on a large one (at least a million features, so that
   the R-tree has several levels and the trigger and schema rows are many).
3. **Layer API**: open, create a layer, read, insert, update, delete, with the
   in-memory serving index and bounding-box queries.
4. **Durable state**: the bookkeeping table, reopen after a crash, export after
   a restart.
5. **Hardening**: files in WAL mode on arrival, files with other virtual tables,
   concurrency (Turso's MVCC), measurement against `rusqlite-gpkg`.

The first two answer whether the approach holds. Stop and reconsider if
milestone 2 fails on a large file.

## Reference: the file format the patcher touches

From <https://www.sqlite.org/fileformat2.html>. All integers are big-endian.

**Database header** (first 100 bytes of page 1):

| Offset | Size | Field | What the patcher does |
|---|---|---|---|
| 16 | 2 | Page size (1 means 65536) | reads |
| 18, 19 | 1 + 1 | File format write and read version: 1 = rollback journal, 2 = WAL | sets both to 1 at export |
| 20 | 1 | Reserved bytes at the end of each page; usable size = page size - this | reads |
| 24 | 4 | File change counter | increments |
| 40 | 4 | Schema cookie | increments |
| 56 | 4 | Text encoding (1 = UTF-8) | refuses others |
| 92 | 4 | Version-valid-for; must equal the file change counter | sets |

**`sqlite_master`** is a table b-tree whose root is page 1. The b-tree page
header of page 1 starts at offset 100; on any other page at offset 0.

- Interior page (type `0x05`): header of 12 bytes, the right-most child pointer
  at header + 8, cells of `child page (4 bytes), rowid (varint)`. The patcher
  only walks these.
- Leaf page (type `0x0d`): header of 8 bytes: type (1), first freeblock (2),
  number of cells (2), start of the cell content area (2), fragmented free bytes
  (1). Then the cell pointer array, 2 bytes per cell. A cell is
  `payload size (varint), rowid (varint), payload[, first overflow page (4)]`.
- A payload is stored on the page entirely when it is at most `usable - 35`
  bytes. Otherwise part of it is on overflow pages; `schema_patch.py` has the
  formula for the local part, which it needs to copy the other cells of the page.
  It refuses to *replace* a cell with overflow.

**Record**: `header size (varint), serial types (varints), values`. The five
columns of `sqlite_master` are `type, name, tbl_name, rootpage, sql`. A text of
`n` bytes has serial type `13 + 2n`. The integer 0 has serial type 8 and no
bytes, which is what `rootpage` is for a view and for a virtual table.

**Replacing a row**: read every cell of the leaf page, replace the one cell
(new payload size, same rowid, new record), then write all cells again from the
end of the usable area downwards, in the order of the cell pointer array; write
the pointers; set first freeblock to 0, the start of the cell content area, and
fragmented free bytes to 0; fill the gap with zeros. Writing the page afresh is
simpler than keeping track of freeblocks and of the fragment limit.

## Reference: the R-tree on disk

The details and figures are in `docs/rtree.md` and at the top of `src/rtree.rs`
of this repository; <https://sqlite.org/rtree.html#shadow_tables> is the source.

For `CREATE VIRTUAL TABLE "<r>" USING rtree(id, minx, maxx, miny, maxy)`:

```sql
CREATE TABLE "<r>_rowid"(rowid INTEGER PRIMARY KEY,nodeno)
CREATE TABLE "<r>_node"(nodeno INTEGER PRIMARY KEY,data)
CREATE TABLE "<r>_parent"(nodeno INTEGER PRIMARY KEY,parentnode)
```

- The root is node 1. `_parent` has a row for every node but the root. `_rowid`
  maps every indexed id to its leaf.
- Every `data` blob has the same size. A new R-tree uses
  `min(page size - 64, 4 + 24 * 51)`, which is 1228 for a page size of 4096; an
  existing one uses the size of node 1. Keep the size when rewriting.
- A node is `depth (u16, only meaningful in the root), cell count (u16)`, then
  cells of 24 bytes: `id (i64), minx, maxx, miny, maxy (f32)`, big-endian. In a
  leaf the id is the feature's id; in an inner node it is the child's `nodeno`.
- The coordinates are `f32`. A minimum must be rounded **down** and a maximum
  **up**, so that the stored box contains the real one (`roundtrip.py` has a
  small `f32()` helper; `src/rtree.rs` has the real one).
- A feature with a NULL or empty geometry has no entry.

## Open questions

- **Does a newer Turso refuse the placeholder dance?** The spike relies on
  Turso accepting triggers it cannot resolve and on `DROP VIEW` of a row it did
  not create. If a release starts to check trigger bodies, the triggers can be
  created after registering the `ST_*` functions as a Turso extension, or as
  the last resort written by the patcher, which then needs to insert rows. Pin the Turso version, and keep `roundtrip.py`'s steps as a test.
- **The Rust API.** The `turso` crate is async. Decide whether the new crate is
  async, or wraps a blocking runtime, and whether `turso_core` is usable
  directly.
- **`sqlite_sequence` and `AUTOINCREMENT`.** GeoPackage feature tables use
  `INTEGER PRIMARY KEY AUTOINCREMENT`. The inserts of the spike worked; check
  that Turso maintains `sqlite_sequence` the way SQLite does.
- **Type affinity and `STRICT`-like behaviour**, the declared types of
  GeoPackage (`POINT`, `MEDIUMINT`, `TEXT(20)` ...), `DATETIME` defaults using
  `strftime()` in `gpkg_contents`: all worked on the sample, none was examined.
- **Other triggers.** `gpkg_tile_matrix_*` and the `gpkg_ogr_contents` feature
  count triggers stay in place while serving. The latter fired correctly.
- **In place or on a copy?** Import and export rewrite the user's file. Working
  on a copy is safer and costs disk space and a copy of a possibly large file.
- **What must `export()` do when the file is open elsewhere?** The patcher has
  no locking. It must run only when no connection is open, and should take the
  same file locks SQLite would, or at least fail when a `-wal` or `-shm` exists.
- **Is the R-tree worth keeping while serving?** An alternative for read-only
  use is to search the shadow tables directly from Rust (read `_node` by
  `nodeno` and walk the tree). That needs no index of our own, but no writes.

## Risks

- **A bug in the patcher corrupts files silently.** This is the main cost of the
  approach. Mitigations: refuse anything unusual, never patch the only copy,
  test against SQLite's `integrity_check` on many generated files.
- **Turso is young and moves fast.** Behaviour around unknown virtual tables
  changed between releases (see the two issues above). The WAL-only journal
  mode, the stripped view SQL and the lax trigger checks are all things a
  release could change.
- **An unpatched file must not reach Turso.** It opens without an error, sees
  only part of the schema, and accepts writes that leave the R-tree stale. The
  design never does this; the API should keep it that way by not exposing a raw
  connection before import has run.
- **The working file is not a GeoPackage.** Anything that reads it between
  import and export, including GDAL, sees `gpkg_extensions` rows for an index
  that does not exist.
