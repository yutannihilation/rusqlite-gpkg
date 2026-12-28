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
  are built in each API's own types (`geo_types` geometries, `OGRGeometry`)
  before the clock starts.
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
`b2d37cf` with [#170](https://github.com/yutannihilation/rusqlite-gpkg/pull/170)
(`2c3e200`) merged into it, `geopackage` 0.15.0, Rust 1.100.1.

GDAL 3.13.4, Linux-6.18.44-fc-v5796-x86_64-with-glibc2.39; Intel(R) Xeon(R) Processor @ 2.30GHz, 4 CPUs. Median of 5 runs (reads: after one warm-up run).

### Points: 1,000,000 rows, 123 MB

**Read, feature by feature**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `GpkgLayer::features()` | 0.503 | 1,986,334 | 0.63x | 252 MB |
| rusqlite-gpkg | `GpkgLayer::features_batch(65536)` | 0.399 | 2,509,212 | 0.80x | 24 MB |
| rusqlite-gpkg | `GpkgLayer::features_batch(1000)` | 0.316 | 3,165,519 | 1.01x | 8 MB |
| GDAL | `OGR_L_GetNextFeature()` | 0.319 | 3,134,271 | 1.00x | 59 MB |
| geopackage | `Layer::features()` | 0.613 | 1,630,111 | 0.52x | 266 MB |
| geopackage | `Layer::cursor()` | 0.299 | 3,342,151 | 1.07x | 8 MB |
| — | plain `rusqlite` (floor) | 0.154 | 6,481,490 | 2.07x | 7 MB |

**Read, as Arrow record batches**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `ArrowGpkgReader` | 0.238 | 4,199,537 | 0.33x | 13 MB |
| GDAL | `OGR_L_GetArrowStream()` | 0.079 | 12,677,887 | 1.00x | 112 MB |
| geopackage | `Layer::read_arrow()` | 0.078 | 12,751,036 | 1.01x | 42 MB |
| geopackage | `Layer::read_arrow()`, 1 thread | 0.160 | 6,235,133 | 0.49x | 15 MB |

**Write in one transaction, feature by feature**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `GpkgLayer::insert()` in `bulk_write()` | 1.835 | 545,087 | 1.46x | 222 MB |
| GDAL | `OGR_L_CreateFeature()` | 2.678 | 373,455 | 1.00x | 224 MB |
| GDAL | `OGR_L_CreateFeature()`, `SPATIAL_INDEX=NO` | 0.984 | 1,015,859 | 2.72x | 188 MB |
| geopackage | `Layer::write_all()` | 1.401 | 713,892 | 1.91x | 273 MB |
| — | plain `rusqlite`, one transaction, R-tree triggers | 12.953 | 77,200 | 0.21x | 130 MB |
| — | plain `rusqlite`, one transaction, no R-tree (floor) | 0.581 | 1,719,835 | 4.61x | 130 MB |

**Write in one transaction, from Arrow record batches**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `ArrowGpkgWriter` in `bulk_write()` | 1.803 | 554,550 | 1.44x | 113 MB |
| GDAL | `OGR_L_WriteArrowBatch()` | 2.597 | 385,060 | 1.00x | 172 MB |
| geopackage | `Layer::write_arrow()` | 1.396 | 716,203 | 1.86x | 158 MB |

**Write with a commit per feature** (5,000 rows)

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `GpkgLayer::insert()` | 3.064 | 1,632 | 0.84x | 8 MB |
| GDAL | `OGR_L_CreateFeature()` | 2.574 | 1,943 | 1.00x | 59 MB |
| geopackage | `Layer::write_all_with()`, `batch_size = 1` | 3.609 | 1,385 | 0.71x | 7 MB |

**Write with a commit per Arrow record batch**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `ArrowGpkgWriter` | 14.644 | 68,286 | 0.18x | 76 MB |
| GDAL | `OGR_L_WriteArrowBatch()` | 2.692 | 371,440 | 1.00x | 169 MB |
| geopackage | `Layer::write_arrow_with()`, `batch_size = 65536` | 15.583 | 64,174 | 0.17x | 83 MB |

### Polygons: 500,000 rows, 215 MB

**Read, feature by feature**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `GpkgLayer::features()` | 0.401 | 1,247,983 | 0.67x | 267 MB |
| rusqlite-gpkg | `GpkgLayer::features_batch(65536)` | 0.392 | 1,275,681 | 0.68x | 42 MB |
| rusqlite-gpkg | `GpkgLayer::features_batch(1000)` | 0.254 | 1,971,566 | 1.05x | 8 MB |
| GDAL | `OGR_L_GetNextFeature()` | 0.267 | 1,875,947 | 1.00x | 59 MB |
| geopackage | `Layer::features()` | 0.383 | 1,306,032 | 0.70x | 336 MB |
| geopackage | `Layer::cursor()` | 0.211 | 2,372,378 | 1.26x | 8 MB |
| — | plain `rusqlite` (floor) | 0.140 | 3,579,482 | 1.91x | 7 MB |

**Read, as Arrow record batches**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `ArrowGpkgReader` | 0.174 | 2,876,936 | 0.49x | 31 MB |
| GDAL | `OGR_L_GetArrowStream()` | 0.085 | 5,905,035 | 1.00x | 280 MB |
| geopackage | `Layer::read_arrow()` | 0.063 | 7,905,013 | 1.34x | 183 MB |
| geopackage | `Layer::read_arrow()`, 1 thread | 0.125 | 3,995,860 | 0.68x | 51 MB |

**Write in one transaction, feature by feature**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `GpkgLayer::insert()` in `bulk_write()` | 1.122 | 445,463 | 1.37x | 253 MB |
| GDAL | `OGR_L_CreateFeature()` | 1.540 | 324,687 | 1.00x | 317 MB |
| GDAL | `OGR_L_CreateFeature()`, `SPATIAL_INDEX=NO` | 0.824 | 606,936 | 1.87x | 299 MB |
| geopackage | `Layer::write_all()` | 0.937 | 533,618 | 1.64x | 276 MB |
| — | plain `rusqlite`, one transaction, R-tree triggers | 6.460 | 77,397 | 0.24x | 306 MB |
| — | plain `rusqlite`, one transaction, no R-tree (floor) | 0.488 | 1,025,017 | 3.16x | 306 MB |

**Write in one transaction, from Arrow record batches**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `ArrowGpkgWriter` in `bulk_write()` | 1.099 | 455,070 | 1.19x | 221 MB |
| GDAL | `OGR_L_WriteArrowBatch()` | 1.306 | 382,785 | 1.00x | 272 MB |
| geopackage | `Layer::write_arrow()` | 0.863 | 579,160 | 1.51x | 202 MB |

**Write with a commit per feature** (5,000 rows)

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `GpkgLayer::insert()` | 2.735 | 1,828 | 0.93x | 10 MB |
| GDAL | `OGR_L_CreateFeature()` | 2.534 | 1,973 | 1.00x | 61 MB |
| geopackage | `Layer::write_all_with()`, `batch_size = 1` | 3.418 | 1,463 | 0.74x | 9 MB |

**Write with a commit per Arrow record batch**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `ArrowGpkgWriter` | 7.040 | 71,024 | 0.18x | 202 MB |
| GDAL | `OGR_L_WriteArrowBatch()` | 1.297 | 385,559 | 1.00x | 272 MB |
| geopackage | `Layer::write_arrow_with()`, `batch_size = 65536` | 6.666 | 75,011 | 0.19x | 202 MB |

## What the numbers say

Writing, how often to commit matters far more than the implementation:

1. **In one transaction, `bulk_write()` is faster than GDAL**: 1.2 to 1.5 times
   its speed. It reaches 75 to 85% of the speed of `geopackage`.
2. **With a commit per feature, all three are about as slow**: 1,400 to 2,000
   features per second, because they wait for the disk. This is what `insert()`
   does outside `bulk_write()`, and it is around 300 times slower than in it.
3. **With a commit per Arrow record batch, `ArrowGpkgWriter` is as fast as
   `geopackage`.** Both update the R-tree row by row, which makes
   `ArrowGpkgWriter` 6 to 8 times slower than in `bulk_write()`. GDAL is 5
   times faster because it builds the R-tree only when the file is closed. The
   two plain `rusqlite` rows show the cost of the triggers alone: 13 to 22 times
   slower with them.

Reading is where it still loses time, most important first:

1. **`ArrowGpkgReader` is 2 to 3 times slower than GDAL**, which reads on
   several threads, and 1.4 to 1.5 times slower than `geopackage` on a single
   thread. It copied every value into a `rusqlite::types::Value` before
   appending it to a builder (fixed after the commit measured here,
   [#102](https://github.com/yutannihilation/rusqlite-gpkg/issues/102)), and
   it reads on one thread
   ([#139](https://github.com/yutannihilation/rusqlite-gpkg/issues/139)).
2. **`features()` reaches about 65% of GDAL's speed**, and about a third of the
   floor's. It allocates the geometry, every `Value`, and the whole result
   `Vec`. `features_batch()` with a small batch does not hold the whole layer in
   memory, and is as fast as GDAL. Since it pages by the primary key instead of
   `OFFSET`
   ([#100](https://github.com/yutannihilation/rusqlite-gpkg/issues/100)), small
   batches are no longer slow: with batches of 1,000 rows, a million points take
   0.3 s instead of 11.5 s.

`for_each_feature()`, which lends each feature without allocating it, is not in
the tables yet.
