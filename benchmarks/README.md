# Benchmarks

Vector read and write speed of `rusqlite-gpkg`, compared with other GeoPackage
implementations:

- [GDAL](https://gdal.org/)'s GPKG driver, through the GDAL C API (`gdal-sys`),
- the [`geopackage`](https://crates.io/crates/geopackage) crate,
- plain `rusqlite` with hand-written SQL, as the floor: what SQLite itself
  costs, with nothing on top.

Raster (tile pyramids) is not covered.

## Running

```sh
python3 benchmarks/run.py
```

This builds the runners, runs every case, and prints the tables below. Useful
options: `--points N`, `--polygons N`, `--iterations N`, `--only
rusqlite-gpkg,geopackage` (to skip GDAL), `--output FILE`.

Requirements:

- Python 3 (standard library only).
- For the GDAL runner: GDAL 3.8 or later with its development files, found by
  `pkg-config`, and `libclang` (the bindings are generated at build time, so
  any GDAL version works). For example, with GDAL from conda-forge in `$ENV`:

  ```sh
  micromamba create -p $ENV -c conda-forge libgdal-core pkg-config
  export PKG_CONFIG_PATH=$ENV/lib/pkgconfig LD_LIBRARY_PATH=$ENV/lib \
         PROJ_DATA=$ENV/share/proj GDAL_DATA=$ENV/share/gdal
  ```

## What is measured

Two synthetic layers, the same for every implementation and every run, in
EPSG:4326, with three property columns (`num` INTEGER, `value` DOUBLE, `name`
TEXT):

- **points**: one XY point per feature,
- **polygons**: one polygon with a ring of 17 vertices per feature.

Every case runs in a process of its own and is timed from opening the file to
closing it.

- **Read, feature by feature**: visit every feature; add up the coordinates of
  every vertex, `num`, `value`, and the length of `name`. The sums must be the
  same for every implementation, so none can skip decoding.
- **Read, as Arrow record batches**: read the layer as batches of 65,536 rows,
  with the geometries as WKB; add up the property columns and the size of the
  WKB. The WKB is not decoded.
- **Write in one transaction, feature by feature**: a bulk load. Create a file
  and a layer, then write every feature in a single transaction. The features
  are built in each API's own types (`geo_types` geometries, `OGRGeometry`, WKB
  for `insert_wkb()`) before the clock starts.
- **Write in one transaction, from Arrow record batches**: the same, from record
  batches of 65,536 rows built before the clock starts.
- **Write with a commit per feature**: not a bulk load, but features that arrive
  one by one and must be on the disk each time. This mostly measures how fast
  the disk syncs, so it has fewer rows.
- **Write with a commit per Arrow record batch**: the same, for record batches.

The read cases read a file written by GDAL, as most GeoPackages are. The first
read only warms the page cache and is not counted.

Peak RSS is of the whole process, so for the write cases it includes the input
data.

## Fairness

- **One runner per implementation.** The runners (`rusqlite-gpkg/`, `gdal/`,
  `geopackage/`) are separate packages, not a workspace, so each
  implementation runs on the SQLite it would normally use: 3.55.0 bundled for `rusqlite-gpkg`, 3.54.1 bundled for `geopackage`, and
  the 3.55.0 GDAL was built with.
- **Defaults, except for `synchronous` in GDAL.** Every implementation runs with
  its default journal mode and spatial index. GDAL and `geopackage` read Arrow
  on up to four threads by default; `rusqlite-gpkg` is single-threaded.
  `synchronous` is `FULL` for all, which is SQLite's default. GDAL turns it off
  for a file it creates, so its commits would not wait for the disk; the runner
  sets `OGR_SQLITE_SYNCHRONOUS=FULL`. This makes GDAL some 20 times slower with
  a commit per feature, but only a few percent in one transaction.
- **Transactions.** When to commit matters far more than the implementation, so
  every table has only cases that commit at the same points:

  | | one transaction | a commit per feature or batch |
  |:--|:--|:--|
  | rusqlite-gpkg | `GpkgLayer::bulk_write()` | default |
  | GDAL | `GDALDatasetStartTransaction()` | default |
  | geopackage | `batch_size = 0` | `batch_size = 1` or `65536`, with `BulkIndexOptions::never_bulk()` |

  `geopackage` needs `never_bulk()` because it otherwise writes 10,000 rows or
  more in one transaction, whatever the `batch_size`.
- **Spatial index.** All three create an R-tree by default. In one transaction,
  all three build it in bulk after the rows are in. With a commit per feature or
  batch, `rusqlite-gpkg` and `geopackage` update it by triggers, row by row, so
  it is up to date at every commit. GDAL still puts it off until the file is
  closed, so it does less work in those tables.
- **`ArrowGpkgWriter` in `bulk_write()`.** The writer creates the layer from
  the first batch, and `bulk_write()` needs the layer, so this case first
  writes an empty batch and then all the batches in `bulk_write()`.

## Results

Run on a shared 4-vCPU cloud VM. The same case can differ by 20 to 30% between
runs, so only larger differences mean something. `rusqlite-gpkg` at commit
`cdd986a`, `geopackage` 0.15.0, Rust 1.97.0.

GDAL 3.13.4, Linux-6.18.44-fc-v5796-x86_64-with-glibc2.39; Intel(R) Xeon(R) Processor @ 2.30GHz, 4 CPUs. Median of 5 runs (reads: after one warm-up run).

### Points: 1,000,000 rows, 123 MB

**Read, feature by feature**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `GpkgLayer::features()` | 0.577 | 1,732,298 | 0.51x | 251 MB |
| rusqlite-gpkg | `GpkgLayer::features_batch(65536)` | 0.680 | 1,470,455 | 0.44x | 23 MB |
| rusqlite-gpkg | `GpkgLayer::features_batch(1000)` | 13.080 | 76,453 | 0.023x | 8 MB |
| GDAL | `OGR_L_GetNextFeature()` | 0.297 | 3,364,709 | 1.00x | 43 MB |
| geopackage | `Layer::features()` | 0.653 | 1,531,831 | 0.46x | 265 MB |
| geopackage | `Layer::cursor()` | 0.300 | 3,336,954 | 0.99x | 7 MB |
| — | plain `rusqlite` (floor) | 0.221 | 4,530,966 | 1.35x | 7 MB |

**Read, as Arrow record batches**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `ArrowGpkgReader` | 0.475 | 2,105,669 | 0.16x | 13 MB |
| GDAL | `OGR_L_GetArrowStream()` | 0.077 | 13,030,420 | 1.00x | 94 MB |
| geopackage | `Layer::read_arrow()` | 0.073 | 13,735,415 | 1.05x | 41 MB |
| geopackage | `Layer::read_arrow()`, 1 thread | 0.161 | 6,223,240 | 0.48x | 14 MB |

**Write, feature by feature**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `GpkgLayer::insert()` | 3.086 (5,000 rows, 1 run) | 1,620 | 0.004x | 7 MB |
| rusqlite-gpkg | `GpkgLayer::insert()` in `bulk_write()` | 1.856 | 538,789 | 1.48x | 222 MB |
| rusqlite-gpkg | `GpkgLayer::insert_wkb()` in `bulk_write()` | 1.943 | 514,565 | 1.41x | 237 MB |
| GDAL | `OGR_L_CreateFeature()` | 2.741 | 364,817 | 1.00x | 208 MB |
| GDAL | `OGR_L_CreateFeature()`, `SPATIAL_INDEX=NO` | 0.890 | 1,124,062 | 3.08x | 173 MB |
| geopackage | `Layer::write_all()` | 1.229 | 813,519 | 2.23x | 273 MB |
| — | plain `rusqlite`, one transaction, R-tree triggers | 13.218 | 75,652 | 0.21x | 130 MB |
| — | plain `rusqlite`, one transaction, no R-tree (floor) | 0.613 | 1,630,135 | 4.47x | 130 MB |

**Write, from Arrow record batches**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `ArrowGpkgWriter` | 15.561 | 64,263 | 0.17x | 73 MB |
| rusqlite-gpkg | `ArrowGpkgWriter` in `bulk_write()` | 1.865 | 536,289 | 1.42x | 115 MB |
| GDAL | `OGR_L_WriteArrowBatch()` | 2.651 | 377,261 | 1.00x | 155 MB |
| geopackage | `Layer::write_arrow()` | 1.322 | 756,561 | 2.01x | 166 MB |

### Polygons: 500,000 rows, 215 MB

**Read, feature by feature**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `GpkgLayer::features()` | 0.450 | 1,112,058 | 0.57x | 267 MB |
| rusqlite-gpkg | `GpkgLayer::features_batch(65536)` | 0.563 | 888,231 | 0.45x | 41 MB |
| rusqlite-gpkg | `GpkgLayer::features_batch(1000)` | 11.382 | 43,930 | 0.022x | 8 MB |
| GDAL | `OGR_L_GetNextFeature()` | 0.255 | 1,962,620 | 1.00x | 44 MB |
| geopackage | `Layer::features()` | 0.376 | 1,328,288 | 0.68x | 335 MB |
| geopackage | `Layer::cursor()` | 0.212 | 2,359,325 | 1.20x | 7 MB |
| — | plain `rusqlite` (floor) | 0.180 | 2,781,703 | 1.42x | 7 MB |

**Read, as Arrow record batches**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `ArrowGpkgReader` | 0.372 | 1,344,513 | 0.22x | 30 MB |
| GDAL | `OGR_L_GetArrowStream()` | 0.081 | 6,205,322 | 1.00x | 268 MB |
| geopackage | `Layer::read_arrow()` | 0.071 | 7,029,976 | 1.13x | 184 MB |
| geopackage | `Layer::read_arrow()`, 1 thread | 0.144 | 3,471,330 | 0.56x | 50 MB |

**Write, feature by feature**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `GpkgLayer::insert()` | 3.223 (5,000 rows, 1 run) | 1,551 | 0.004x | 10 MB |
| rusqlite-gpkg | `GpkgLayer::insert()` in `bulk_write()` | 1.156 | 432,605 | 1.21x | 252 MB |
| rusqlite-gpkg | `GpkgLayer::insert_wkb()` in `bulk_write()` | 1.185 | 422,014 | 1.18x | 352 MB |
| GDAL | `OGR_L_CreateFeature()` | 1.401 | 356,998 | 1.00x | 301 MB |
| GDAL | `OGR_L_CreateFeature()`, `SPATIAL_INDEX=NO` | 0.692 | 722,083 | 2.02x | 283 MB |
| geopackage | `Layer::write_all()` | 0.890 | 561,598 | 1.57x | 277 MB |
| — | plain `rusqlite`, one transaction, R-tree triggers | 6.848 | 73,009 | 0.20x | 305 MB |
| — | plain `rusqlite`, one transaction, no R-tree (floor) | 0.574 | 871,382 | 2.44x | 305 MB |

**Write, from Arrow record batches**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `ArrowGpkgWriter` | 7.585 | 65,917 | 0.16x | 201 MB |
| rusqlite-gpkg | `ArrowGpkgWriter` in `bulk_write()` | 1.120 | 446,556 | 1.07x | 220 MB |
| GDAL | `OGR_L_WriteArrowBatch()` | 1.195 | 418,298 | 1.00x | 257 MB |
| geopackage | `Layer::write_arrow()` | 0.798 | 626,855 | 1.50x | 201 MB |

## What the numbers say

Writing, `rusqlite-gpkg` is fast when `GpkgLayer::bulk_write()` is used:

1. **`bulk_write()` is on a par with GDAL or faster**: 1.2 to 1.5 times GDAL's
   speed for `insert()`, and 1.1 to 1.4 times for `ArrowGpkgWriter`. It reaches
   65 to 75% of the speed of `geopackage`.
2. **Without it, `insert()` commits every row** and writes about 1,600 rows per
   second, around 300 times slower.
3. **Without it, `ArrowGpkgWriter` updates the R-tree row by row.** It writes
   each batch in one transaction, but the triggers make it 7 to 8 times slower
   than in `bulk_write()`, and 6 times slower than GDAL. The two plain
   `rusqlite` rows show the same cost: 12 to 22 times slower with the triggers.
4. **`insert_wkb()` is no faster than `insert()`** with geometries this simple.
   What it saves is decoding WKB that the caller already has, which is not part
   of the measured time.

Reading is where it still loses time, most important first:

1. **`features_batch()` pages with `LIMIT ... OFFSET`.** SQLite steps over the
   skipped rows for every batch, so the time grows with the square of the
   number of rows: with batches of 1,000 rows, a million points take 13 s
   instead of 0.6 s. Even with batches of 65,536 rows it is slower than
   `features()`.
2. **`ArrowGpkgReader` is 5 to 6 times slower than GDAL**, and 2.6 to 3 times
   slower than `geopackage` on a single thread. It shares the `OFFSET` paging
   and copies every value into a `rusqlite::types::Value` before appending it
   to a builder.
3. **`features()` reaches 50 to 60% of GDAL's speed**, and about 40% of the
   floor's. It allocates the geometry, every `Value`, and the whole result
   `Vec`; `geopackage`'s materialising `Layer::features()` is not much faster,
   while its streaming `Layer::cursor()` is about as fast as GDAL or faster.
