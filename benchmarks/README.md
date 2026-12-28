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
`e4a9931`, `geopackage` 0.15.0, Rust 1.100.1.

GDAL 3.13.4, Linux-6.18.44-fc-v5796-x86_64-with-glibc2.39; Intel(R) Xeon(R) Processor @ 2.30GHz, 4 CPUs. Median of 5 runs (reads: after one warm-up run).

### Points: 1,000,000 rows, 123 MB

**Read, feature by feature**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `GpkgLayer::features()` | 0.536 | 1,865,552 | 0.58x | 251 MB |
| rusqlite-gpkg | `GpkgLayer::features_batch(65536)` | 0.626 | 1,596,312 | 0.50x | 23 MB |
| rusqlite-gpkg | `GpkgLayer::features_batch(1000)` | 11.500 | 86,954 | 0.027x | 7 MB |
| GDAL | `OGR_L_GetNextFeature()` | 0.311 | 3,213,786 | 1.00x | 59 MB |
| geopackage | `Layer::features()` | 0.599 | 1,668,431 | 0.52x | 266 MB |
| geopackage | `Layer::cursor()` | 0.273 | 3,667,040 | 1.14x | 7 MB |
| — | plain `rusqlite` (floor) | 0.197 | 5,084,737 | 1.58x | 7 MB |

**Read, as Arrow record batches**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `ArrowGpkgReader` | 0.449 | 2,226,423 | 0.16x | 12 MB |
| GDAL | `OGR_L_GetArrowStream()` | 0.071 | 14,162,902 | 1.00x | 110 MB |
| geopackage | `Layer::read_arrow()` | 0.072 | 13,961,118 | 0.99x | 42 MB |
| geopackage | `Layer::read_arrow()`, 1 thread | 0.153 | 6,516,526 | 0.46x | 15 MB |

**Write in one transaction, feature by feature**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `GpkgLayer::insert()` in `bulk_write()` | 1.714 | 583,408 | 1.42x | 222 MB |
| rusqlite-gpkg | `GpkgLayer::insert_wkb()` in `bulk_write()` | 1.671 | 598,547 | 1.45x | 237 MB |
| GDAL | `OGR_L_CreateFeature()` | 2.428 | 411,824 | 1.00x | 224 MB |
| GDAL | `OGR_L_CreateFeature()`, `SPATIAL_INDEX=NO` | 0.923 | 1,083,942 | 2.63x | 188 MB |
| geopackage | `Layer::write_all()` | 1.203 | 831,210 | 2.02x | 273 MB |
| — | plain `rusqlite`, one transaction, R-tree triggers | 12.300 | 81,300 | 0.20x | 129 MB |
| — | plain `rusqlite`, one transaction, no R-tree (floor) | 0.575 | 1,740,629 | 4.23x | 129 MB |

**Write in one transaction, from Arrow record batches**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `ArrowGpkgWriter` in `bulk_write()` | 1.722 | 580,629 | 1.36x | 116 MB |
| GDAL | `OGR_L_WriteArrowBatch()` | 2.338 | 427,788 | 1.00x | 170 MB |
| geopackage | `Layer::write_arrow()` | 1.254 | 797,676 | 1.86x | 167 MB |

**Write with a commit per feature** (5,000 rows)

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `GpkgLayer::insert()` | 2.874 | 1,740 | 0.86x | 7 MB |
| GDAL | `OGR_L_CreateFeature()` | 2.483 | 2,014 | 1.00x | 60 MB |
| geopackage | `Layer::write_all_with()`, `batch_size = 1` | 3.482 | 1,436 | 0.71x | 7 MB |

**Write with a commit per Arrow record batch**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `ArrowGpkgWriter` | 14.453 | 69,192 | 0.16x | 76 MB |
| GDAL | `OGR_L_WriteArrowBatch()` | 2.318 | 431,476 | 1.00x | 171 MB |
| geopackage | `Layer::write_arrow_with()`, `batch_size = 65536` | 14.350 | 69,687 | 0.16x | 86 MB |

### Polygons: 500,000 rows, 215 MB

**Read, feature by feature**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `GpkgLayer::features()` | 0.406 | 1,231,765 | 0.62x | 267 MB |
| rusqlite-gpkg | `GpkgLayer::features_batch(65536)` | 0.532 | 940,563 | 0.48x | 41 MB |
| rusqlite-gpkg | `GpkgLayer::features_batch(1000)` | 10.074 | 49,635 | 0.025x | 7 MB |
| GDAL | `OGR_L_GetNextFeature()` | 0.253 | 1,977,113 | 1.00x | 59 MB |
| geopackage | `Layer::features()` | 0.392 | 1,275,300 | 0.65x | 335 MB |
| geopackage | `Layer::cursor()` | 0.202 | 2,470,728 | 1.25x | 7 MB |
| — | plain `rusqlite` (floor) | 0.162 | 3,077,785 | 1.56x | 7 MB |

**Read, as Arrow record batches**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `ArrowGpkgReader` | 0.334 | 1,497,414 | 0.23x | 30 MB |
| GDAL | `OGR_L_GetArrowStream()` | 0.077 | 6,511,349 | 1.00x | 284 MB |
| geopackage | `Layer::read_arrow()` | 0.055 | 9,124,670 | 1.40x | 184 MB |
| geopackage | `Layer::read_arrow()`, 1 thread | 0.125 | 3,994,520 | 0.61x | 51 MB |

**Write in one transaction, feature by feature**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `GpkgLayer::insert()` in `bulk_write()` | 1.045 | 478,522 | 1.25x | 252 MB |
| rusqlite-gpkg | `GpkgLayer::insert_wkb()` in `bulk_write()` | 1.031 | 484,922 | 1.27x | 351 MB |
| GDAL | `OGR_L_CreateFeature()` | 1.309 | 382,068 | 1.00x | 317 MB |
| GDAL | `OGR_L_CreateFeature()`, `SPATIAL_INDEX=NO` | 0.720 | 694,043 | 1.82x | 299 MB |
| geopackage | `Layer::write_all()` | 0.817 | 611,720 | 1.60x | 277 MB |
| — | plain `rusqlite`, one transaction, R-tree triggers | 6.417 | 77,914 | 0.20x | 305 MB |
| — | plain `rusqlite`, one transaction, no R-tree (floor) | 0.492 | 1,017,255 | 2.66x | 305 MB |

**Write in one transaction, from Arrow record batches**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `ArrowGpkgWriter` in `bulk_write()` | 1.009 | 495,776 | 1.21x | 221 MB |
| GDAL | `OGR_L_WriteArrowBatch()` | 1.219 | 410,243 | 1.00x | 272 MB |
| geopackage | `Layer::write_arrow()` | 0.804 | 622,059 | 1.52x | 201 MB |

**Write with a commit per feature** (5,000 rows)

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `GpkgLayer::insert()` | 3.038 | 1,646 | 0.87x | 10 MB |
| GDAL | `OGR_L_CreateFeature()` | 2.634 | 1,898 | 1.00x | 61 MB |
| geopackage | `Layer::write_all_with()`, `batch_size = 1` | 3.585 | 1,395 | 0.73x | 9 MB |

**Write with a commit per Arrow record batch**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `ArrowGpkgWriter` | 6.785 | 73,688 | 0.19x | 201 MB |
| GDAL | `OGR_L_WriteArrowBatch()` | 1.317 | 379,545 | 1.00x | 272 MB |
| geopackage | `Layer::write_arrow_with()`, `batch_size = 65536` | 6.435 | 77,705 | 0.20x | 201 MB |

## What the numbers say

Writing, how often to commit matters far more than the implementation:

1. **In one transaction, `bulk_write()` is faster than GDAL**: 1.2 to 1.5 times
   its speed. It reaches 70 to 80% of the speed of `geopackage`.
2. **With a commit per feature, all three are about as slow**: 1,400 to 2,000
   features per second, because they wait for the disk. This is what `insert()`
   does outside `bulk_write()`, and it is around 300 times slower than in it.
3. **With a commit per Arrow record batch, `ArrowGpkgWriter` is as fast as
   `geopackage`.** Both update the R-tree row by row, which makes
   `ArrowGpkgWriter` 7 to 8 times slower than in `bulk_write()`. GDAL is 5 to 6
   times faster because it builds the R-tree only when the file is closed. The
   two plain `rusqlite` rows show the cost of the triggers alone: 13 to 21 times
   slower with them.
4. **`insert_wkb()` is no faster than `insert()`** with geometries this simple.
   What it saves is decoding WKB that the caller already has, which is not part
   of the measured time.

Reading is where it still loses time, most important first:

1. **`features_batch()` pages with `LIMIT ... OFFSET`.** SQLite steps over the
   skipped rows for every batch, so the time grows with the square of the
   number of rows: with batches of 1,000 rows, a million points take 12 s
   instead of 0.5 s. Even with batches of 65,536 rows it is slower than
   `features()`.
2. **`ArrowGpkgReader` is 4 to 6 times slower than GDAL**, and 2.7 to 2.9 times
   slower than `geopackage` on a single thread. It shares the `OFFSET` paging
   and copies every value into a `rusqlite::types::Value` before appending it
   to a builder.
3. **`features()` reaches about 60% of GDAL's speed**, and about 40% of the
   floor's. It allocates the geometry, every `Value`, and the whole result
   `Vec`; `geopackage`'s materialising `Layer::features()` is not much faster,
   while its streaming `Layer::cursor()` is 1.1 to 1.3 times as fast as GDAL.
