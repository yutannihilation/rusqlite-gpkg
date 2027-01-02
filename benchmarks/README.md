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
- **One feature at a time.** `GpkgLayer::for_each_feature()` is the counterpart of
  `Layer::cursor()` of `geopackage`: both step through a single query and hold
  one row at a time. They still differ in what they hand over:
  `for_each_feature()` lends the row, while `cursor()` copies it into a
  `Feature` that can be kept.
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
`6653b1a`, `geopackage` 0.15.0, Rust 1.100.1.

GDAL 3.13.4, Linux-6.18.44-fc-v5796-x86_64-with-glibc2.39; Intel(R) Xeon(R) Processor @ 2.10GHz, 4 CPUs. Median of 5 runs (reads: after one warm-up run).

### Points: 1,000,000 rows, 123 MB

**Read, feature by feature**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `GpkgLayer::features()` | 0.556 | 1,799,654 | 0.79x | 252 MB |
| rusqlite-gpkg | `GpkgLayer::features_batch(65536)` | 0.440 | 2,273,564 | 1.00x | 24 MB |
| rusqlite-gpkg | `GpkgLayer::features_batch(1000)` | 0.416 | 2,406,145 | 1.06x | 8 MB |
| rusqlite-gpkg | `GpkgLayer::for_each_feature()` | 0.266 | 3,760,296 | 1.65x | 8 MB |
| GDAL | `OGR_L_GetNextFeature()` | 0.440 | 2,274,446 | 1.00x | 59 MB |
| geopackage | `Layer::features()` | 0.675 | 1,481,916 | 0.65x | 265 MB |
| geopackage | `Layer::cursor()` | 0.382 | 2,616,671 | 1.15x | 8 MB |
| — | plain `rusqlite` (floor) | 0.224 | 4,473,332 | 1.97x | 7 MB |

**Read, as Arrow record batches**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `ArrowGpkgReader` | 0.279 | 3,588,815 | 0.24x | 15 MB |
| GDAL | `OGR_L_GetArrowStream()` | 0.068 | 14,755,792 | 1.00x | 116 MB |
| geopackage | `Layer::read_arrow()` | 0.065 | 15,341,306 | 1.04x | 42 MB |
| geopackage | `Layer::read_arrow()`, 1 thread | 0.197 | 5,086,082 | 0.34x | 15 MB |

**Write in one transaction, feature by feature**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `GpkgLayer::insert()` in `bulk_write()` | 1.733 | 576,993 | 1.88x | 226 MB |
| GDAL | `OGR_L_CreateFeature()` | 3.262 | 306,567 | 1.00x | 224 MB |
| GDAL | `OGR_L_CreateFeature()`, `SPATIAL_INDEX=NO` | 1.316 | 759,899 | 2.48x | 188 MB |
| geopackage | `Layer::write_all()` | 1.591 | 628,469 | 2.05x | 273 MB |
| — | plain `rusqlite`, one transaction, R-tree triggers | 15.307 | 65,331 | 0.21x | 130 MB |
| — | plain `rusqlite`, one transaction, no R-tree (floor) | 0.778 | 1,285,714 | 4.19x | 130 MB |

**Write in one transaction, from Arrow record batches**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `ArrowGpkgWriter` in `bulk_write()` | 1.718 | 581,980 | 1.81x | 117 MB |
| GDAL | `OGR_L_WriteArrowBatch()` | 3.102 | 322,378 | 1.00x | 171 MB |
| geopackage | `Layer::write_arrow()` | 1.586 | 630,540 | 1.96x | 158 MB |

**Write with a commit per feature** (5,000 rows)

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `GpkgLayer::insert()` | 2.628 | 1,902 | 1.00x | 8 MB |
| GDAL | `OGR_L_CreateFeature()` | 2.617 | 1,911 | 1.00x | 59 MB |
| geopackage | `Layer::write_all_with()`, `batch_size = 1` | 3.614 | 1,384 | 0.72x | 7 MB |

**Write with a commit per Arrow record batch**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `ArrowGpkgWriter` | 17.559 | 56,952 | 0.18x | 81 MB |
| GDAL | `OGR_L_WriteArrowBatch()` | 3.188 | 313,657 | 1.00x | 170 MB |
| geopackage | `Layer::write_arrow_with()`, `batch_size = 65536` | 17.801 | 56,176 | 0.18x | 84 MB |

### Polygons: 500,000 rows, 215 MB

**Read, feature by feature**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `GpkgLayer::features()` | 0.403 | 1,239,486 | 0.90x | 267 MB |
| rusqlite-gpkg | `GpkgLayer::features_batch(65536)` | 0.363 | 1,378,265 | 1.00x | 42 MB |
| rusqlite-gpkg | `GpkgLayer::features_batch(1000)` | 0.292 | 1,713,156 | 1.24x | 8 MB |
| rusqlite-gpkg | `GpkgLayer::for_each_feature()` | 0.219 | 2,285,599 | 1.65x | 8 MB |
| GDAL | `OGR_L_GetNextFeature()` | 0.361 | 1,383,878 | 1.00x | 59 MB |
| geopackage | `Layer::features()` | 0.431 | 1,160,272 | 0.84x | 336 MB |
| geopackage | `Layer::cursor()` | 0.283 | 1,767,728 | 1.28x | 7 MB |
| — | plain `rusqlite` (floor) | 0.191 | 2,621,404 | 1.89x | 7 MB |

**Read, as Arrow record batches**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `ArrowGpkgReader` | 0.205 | 2,441,991 | 0.36x | 31 MB |
| GDAL | `OGR_L_GetArrowStream()` | 0.074 | 6,769,106 | 1.00x | 284 MB |
| geopackage | `Layer::read_arrow()` | 0.059 | 8,474,720 | 1.25x | 185 MB |
| geopackage | `Layer::read_arrow()`, 1 thread | 0.150 | 3,332,123 | 0.49x | 51 MB |

**Write in one transaction, feature by feature**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `GpkgLayer::insert()` in `bulk_write()` | 1.154 | 433,339 | 1.48x | 255 MB |
| GDAL | `OGR_L_CreateFeature()` | 1.705 | 293,213 | 1.00x | 317 MB |
| GDAL | `OGR_L_CreateFeature()`, `SPATIAL_INDEX=NO` | 0.913 | 547,815 | 1.87x | 299 MB |
| geopackage | `Layer::write_all()` | 1.005 | 497,759 | 1.70x | 276 MB |
| — | plain `rusqlite`, one transaction, R-tree triggers | 7.795 | 64,146 | 0.22x | 306 MB |
| — | plain `rusqlite`, one transaction, no R-tree (floor) | 0.580 | 861,781 | 2.94x | 306 MB |

**Write in one transaction, from Arrow record batches**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `ArrowGpkgWriter` in `bulk_write()` | 1.072 | 466,319 | 1.53x | 221 MB |
| GDAL | `OGR_L_WriteArrowBatch()` | 1.641 | 304,702 | 1.00x | 272 MB |
| geopackage | `Layer::write_arrow()` | 1.031 | 484,751 | 1.59x | 202 MB |

**Write with a commit per feature** (5,000 rows)

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `GpkgLayer::insert()` | 3.050 | 1,639 | 0.84x | 11 MB |
| GDAL | `OGR_L_CreateFeature()` | 2.576 | 1,941 | 1.00x | 61 MB |
| geopackage | `Layer::write_all_with()`, `batch_size = 1` | 3.620 | 1,381 | 0.71x | 9 MB |

**Write with a commit per Arrow record batch**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `ArrowGpkgWriter` | 7.993 | 62,553 | 0.20x | 203 MB |
| GDAL | `OGR_L_WriteArrowBatch()` | 1.587 | 315,130 | 1.00x | 272 MB |
| geopackage | `Layer::write_arrow_with()`, `batch_size = 65536` | 8.325 | 60,057 | 0.19x | 201 MB |

## What the numbers say

Writing, how often to commit matters far more than the implementation:

1. **In one transaction, `bulk_write()` is faster than GDAL**: 1.5 to 1.9 times
   its speed. It reaches 87 to 96% of the speed of `geopackage`.
2. **With a commit per feature, all three are about as slow**: 1,400 to 1,900
   features per second, because they wait for the disk. This is what `insert()`
   does outside `bulk_write()`, and it is 260 to 300 times slower than in it.
3. **With a commit per Arrow record batch, `ArrowGpkgWriter` is as fast as
   `geopackage`.** Both update the R-tree row by row, which makes
   `ArrowGpkgWriter` 7 to 10 times slower than in `bulk_write()`. GDAL is 5
   times faster because it builds the R-tree only when the file is closed. The
   two plain `rusqlite` rows show the cost of the triggers alone: 13 to 20 times
   slower with them.

Reading, it depends on the API:

1. **`for_each_feature()` is the fastest way to read feature by feature**: 1.65
   times the speed of GDAL, 1.3 to 1.4 times that of `Layer::cursor()` of
   `geopackage`, and about 85% of the floor's. It lends each feature without
   allocating it.
2. **`features()` reaches 80 to 90% of GDAL's speed**, and 40 to 47% of the
   floor's. It allocates the geometry, every `Value`, and the whole result
   `Vec`. `features_batch()` with a small batch does not hold the whole layer in
   memory, and is at least as fast as GDAL. Since it pages by the primary key instead of
   `OFFSET`
   ([#100](https://github.com/yutannihilation/rusqlite-gpkg/issues/100)), small
   batches are no longer slow: with batches of 1,000 rows, a million points take
   0.4 s instead of 11.5 s.
3. **`ArrowGpkgReader` is where it still loses time: it is 3 to 4 times slower
   than GDAL**, which reads on several threads, while it reads on one
   ([#139](https://github.com/yutannihilation/rusqlite-gpkg/issues/139)). It is
   also about 1.4 times slower than `geopackage` on a single thread. No longer
   copying every value into a `rusqlite::types::Value`
   ([#102](https://github.com/yutannihilation/rusqlite-gpkg/issues/102)) made it
   about 15% faster, but about half of that went into returning the primary key
   as a column ([#173](https://github.com/yutannihilation/rusqlite-gpkg/pull/173)),
   as GDAL and `geopackage` also do.
