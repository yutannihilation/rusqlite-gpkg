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
`1f9b49b`, `geopackage` 0.15.0, Rust 1.100.1.

GDAL 3.13.4, Linux-6.18.44-fc-v5796-x86_64-with-glibc2.39; Intel(R) Xeon(R) Processor @ 2.10GHz, 4 CPUs. Median of 5 runs (reads: after one warm-up run).

### Points: 1,000,000 rows, 123 MB

**Read, feature by feature**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `GpkgLayer::features()` | 0.509 | 1,966,120 | 0.75x | 252 MB |
| rusqlite-gpkg | `GpkgLayer::features_batch(65536)` | 0.385 | 2,598,246 | 0.99x | 24 MB |
| rusqlite-gpkg | `GpkgLayer::features_batch(1000)` | 0.363 | 2,756,153 | 1.05x | 8 MB |
| GDAL | `OGR_L_GetNextFeature()` | 0.379 | 2,637,058 | 1.00x | 59 MB |
| geopackage | `Layer::features()` | 0.634 | 1,576,452 | 0.60x | 266 MB |
| geopackage | `Layer::cursor()` | 0.329 | 3,036,348 | 1.15x | 7 MB |
| — | plain `rusqlite` (floor) | 0.192 | 5,218,417 | 1.98x | 7 MB |

**Read, as Arrow record batches**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `ArrowGpkgReader` | 0.246 | 4,070,335 | 0.26x | 13 MB |
| GDAL | `OGR_L_GetArrowStream()` | 0.064 | 15,555,123 | 1.00x | 109 MB |
| geopackage | `Layer::read_arrow()` | 0.062 | 16,028,980 | 1.03x | 41 MB |
| geopackage | `Layer::read_arrow()`, 1 thread | 0.170 | 5,873,732 | 0.38x | 15 MB |

**Write in one transaction, feature by feature**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `GpkgLayer::insert()` in `bulk_write()` | 1.765 | 566,495 | 1.54x | 225 MB |
| GDAL | `OGR_L_CreateFeature()` | 2.727 | 366,679 | 1.00x | 224 MB |
| GDAL | `OGR_L_CreateFeature()`, `SPATIAL_INDEX=NO` | 1.106 | 904,030 | 2.47x | 188 MB |
| geopackage | `Layer::write_all()` | 1.370 | 729,769 | 1.99x | 273 MB |
| — | plain `rusqlite`, one transaction, R-tree triggers | 13.074 | 76,489 | 0.21x | 130 MB |
| — | plain `rusqlite`, one transaction, no R-tree (floor) | 0.646 | 1,547,909 | 4.22x | 130 MB |

**Write in one transaction, from Arrow record batches**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `ArrowGpkgWriter` in `bulk_write()` | 1.483 | 674,424 | 1.74x | 118 MB |
| GDAL | `OGR_L_WriteArrowBatch()` | 2.587 | 386,606 | 1.00x | 170 MB |
| geopackage | `Layer::write_arrow()` | 1.405 | 711,844 | 1.84x | 167 MB |

**Write with a commit per feature** (5,000 rows)

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `GpkgLayer::insert()` | 2.203 | 2,270 | 0.86x | 8 MB |
| GDAL | `OGR_L_CreateFeature()` | 1.887 | 2,650 | 1.00x | 59 MB |
| geopackage | `Layer::write_all_with()`, `batch_size = 1` | 2.458 | 2,034 | 0.77x | 7 MB |

**Write with a commit per Arrow record batch**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `ArrowGpkgWriter` | 14.825 | 67,454 | 0.18x | 81 MB |
| GDAL | `OGR_L_WriteArrowBatch()` | 2.672 | 374,219 | 1.00x | 171 MB |
| geopackage | `Layer::write_arrow_with()`, `batch_size = 65536` | 15.013 | 66,610 | 0.18x | 86 MB |

### Polygons: 500,000 rows, 215 MB

**Read, feature by feature**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `GpkgLayer::features()` | 0.389 | 1,285,324 | 0.76x | 267 MB |
| rusqlite-gpkg | `GpkgLayer::features_batch(65536)` | 0.304 | 1,643,426 | 0.97x | 42 MB |
| rusqlite-gpkg | `GpkgLayer::features_batch(1000)` | 0.246 | 2,033,777 | 1.21x | 8 MB |
| GDAL | `OGR_L_GetNextFeature()` | 0.296 | 1,687,561 | 1.00x | 59 MB |
| geopackage | `Layer::features()` | 0.369 | 1,355,745 | 0.80x | 335 MB |
| geopackage | `Layer::cursor()` | 0.232 | 2,153,080 | 1.28x | 8 MB |
| — | plain `rusqlite` (floor) | 0.162 | 3,083,888 | 1.83x | 7 MB |

**Read, as Arrow record batches**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `ArrowGpkgReader` | 0.164 | 3,056,487 | 0.40x | 31 MB |
| GDAL | `OGR_L_GetArrowStream()` | 0.066 | 7,558,236 | 1.00x | 284 MB |
| geopackage | `Layer::read_arrow()` | 0.048 | 10,522,550 | 1.39x | 184 MB |
| geopackage | `Layer::read_arrow()`, 1 thread | 0.122 | 4,094,032 | 0.54x | 51 MB |

**Write in one transaction, feature by feature**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `GpkgLayer::insert()` in `bulk_write()` | 1.109 | 450,821 | 1.30x | 254 MB |
| GDAL | `OGR_L_CreateFeature()` | 1.437 | 348,015 | 1.00x | 317 MB |
| GDAL | `OGR_L_CreateFeature()`, `SPATIAL_INDEX=NO` | 0.765 | 653,881 | 1.88x | 299 MB |
| geopackage | `Layer::write_all()` | 0.874 | 571,863 | 1.64x | 277 MB |
| — | plain `rusqlite`, one transaction, R-tree triggers | 6.772 | 73,834 | 0.21x | 305 MB |
| — | plain `rusqlite`, one transaction, no R-tree (floor) | 0.521 | 958,911 | 2.76x | 305 MB |

**Write in one transaction, from Arrow record batches**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `ArrowGpkgWriter` in `bulk_write()` | 0.995 | 502,332 | 1.36x | 221 MB |
| GDAL | `OGR_L_WriteArrowBatch()` | 1.350 | 370,372 | 1.00x | 272 MB |
| geopackage | `Layer::write_arrow()` | 0.892 | 560,512 | 1.51x | 201 MB |

**Write with a commit per feature** (5,000 rows)

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `GpkgLayer::insert()` | 2.329 | 2,147 | 0.84x | 10 MB |
| GDAL | `OGR_L_CreateFeature()` | 1.958 | 2,553 | 1.00x | 61 MB |
| geopackage | `Layer::write_all_with()`, `batch_size = 1` | 2.516 | 1,987 | 0.78x | 9 MB |

**Write with a commit per Arrow record batch**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `ArrowGpkgWriter` | 6.885 | 72,622 | 0.21x | 202 MB |
| GDAL | `OGR_L_WriteArrowBatch()` | 1.412 | 354,073 | 1.00x | 272 MB |
| geopackage | `Layer::write_arrow_with()`, `batch_size = 65536` | 7.187 | 69,569 | 0.20x | 201 MB |

## What the numbers say

Writing, how often to commit matters far more than the implementation:

1. **In one transaction, `bulk_write()` is faster than GDAL**: 1.3 to 1.7 times
   its speed. It reaches 78 to 95% of the speed of `geopackage`.
2. **With a commit per feature, all three are about as slow**: 2,000 to 2,700
   features per second, because they wait for the disk. This is what `insert()`
   does outside `bulk_write()`, and it is 200 to 250 times slower than in it.
3. **With a commit per Arrow record batch, `ArrowGpkgWriter` is as fast as
   `geopackage`.** Both update the R-tree row by row, which makes
   `ArrowGpkgWriter` 7 to 10 times slower than in `bulk_write()`. GDAL is 5
   times faster because it builds the R-tree only when the file is closed. The
   two plain `rusqlite` rows show the cost of the triggers alone: 13 to 20 times
   slower with them.

Reading is where it still loses time, most important first:

1. **`ArrowGpkgReader` is 2.5 to 4 times slower than GDAL**, which reads on
   several threads, while it reads on one
   ([#139](https://github.com/yutannihilation/rusqlite-gpkg/issues/139)). It is
   also 1.3 to 1.5 times slower than `geopackage` on a single thread. No longer
   copying every value into a `rusqlite::types::Value`
   ([#102](https://github.com/yutannihilation/rusqlite-gpkg/issues/102)) made it
   about 15% faster, but about half of that went into returning the primary key
   as a column ([#173](https://github.com/yutannihilation/rusqlite-gpkg/pull/173)),
   as GDAL and `geopackage` also do.
2. **`features()` reaches about 75% of GDAL's speed**, and about 40% of the
   floor's. It allocates the geometry, every `Value`, and the whole result
   `Vec`. `features_batch()` with a small batch does not hold the whole layer in
   memory, and is at least as fast as GDAL. Since it pages by the primary key instead of
   `OFFSET`
   ([#100](https://github.com/yutannihilation/rusqlite-gpkg/issues/100)), small
   batches are no longer slow: with batches of 1,000 rows, a million points take
   0.4 s instead of 11.5 s.

`for_each_feature()`, which lends each feature without allocating it, is not in
the tables yet.
