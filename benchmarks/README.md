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
- **Write, feature by feature**: create a file and a layer, then write every
  feature. The features are built in each API's own types (`geo_types`
  geometries, `OGRGeometry`, WKB for `insert_wkb()`) before the clock starts.
- **Write, from Arrow record batches**: the same, from record batches of 65,536
  rows built before the clock starts.

The read cases read a file written by GDAL, as most GeoPackages are. The first
read only warms the page cache and is not counted.

Peak RSS is of the whole process, so for the write cases it includes the input
data.

## Fairness

- **One runner per implementation.** The runners (`rusqlite-gpkg/`, `gdal/`,
  `geopackage/`) are separate packages, not a workspace, so each
  implementation runs on the SQLite it would normally use: 3.55.0 bundled for `rusqlite-gpkg`, 3.54.1 bundled for `geopackage`, and
  the 3.55.0 GDAL was built with.
- **Defaults.** Every implementation runs with its defaults: journal mode,
  `synchronous`, spatial index. GDAL and `geopackage` read Arrow on up to four
  threads by default; `rusqlite-gpkg` is single-threaded.
- **Transactions.** GDAL writes inside `GDALDatasetStartTransaction()`, and
  `geopackage` in one transaction (`batch_size = 0`), as their documentation
  recommends for bulk loads. The counterpart in `rusqlite-gpkg` is
  `GpkgLayer::bulk_write()`. Without it, `insert()` commits every row, and
  `ArrowGpkgWriter` every record batch. The case that commits every row is run
  once and with fewer rows, as noted in the tables; its rate does not depend on
  the number of rows.
- **Spatial index.** All three create an R-tree by default. GDAL,
  `geopackage`, and `bulk_write()` build it in bulk after the rows are in;
  without `bulk_write()`, `rusqlite-gpkg` updates it by triggers, row by row.
- **`ArrowGpkgWriter` in `bulk_write()`.** The writer creates the layer from
  the first batch, and `bulk_write()` needs the layer, so this case first
  writes an empty batch and then all the batches in `bulk_write()`.

## Results

Run on a 4-vCPU cloud VM, so differences of several percent between runs are
noise. `rusqlite-gpkg` at commit `fd526ee`, `geopackage` 0.15.0, Rust 1.97.0.

GDAL 3.13.4, Linux-6.18.44-fc-v5705-x86_64-with-glibc2.39; Intel(R) Xeon(R) Processor @ 2.30GHz, 4 CPUs. Median of 5 runs (reads: after one warm-up run).

### Points: 1,000,000 rows, 123 MB

**Read, feature by feature**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `GpkgLayer::features()` | 0.458 | 2,182,896 | 0.67x | 251 MB |
| rusqlite-gpkg | `GpkgLayer::features_batch(65536)` | 0.560 | 1,787,157 | 0.55x | 23 MB |
| rusqlite-gpkg | `GpkgLayer::features_batch(1000)` | 10.061 | 99,394 | 0.031x | 8 MB |
| GDAL | `OGR_L_GetNextFeature()` | 0.308 | 3,246,131 | 1.00x | 43 MB |
| geopackage | `Layer::features()` | 0.531 | 1,881,905 | 0.58x | 266 MB |
| geopackage | `Layer::cursor()` | 0.276 | 3,627,644 | 1.12x | 8 MB |
| — | plain `rusqlite` (floor) | 0.202 | 4,942,103 | 1.52x | 7 MB |

**Read, as Arrow record batches**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `ArrowGpkgReader` | 0.424 | 2,359,537 | 0.16x | 12 MB |
| GDAL | `OGR_L_GetArrowStream()` | 0.068 | 14,724,938 | 1.00x | 95 MB |
| geopackage | `Layer::read_arrow()` | 0.068 | 14,626,726 | 0.99x | 42 MB |
| geopackage | `Layer::read_arrow()`, 1 thread | 0.147 | 6,809,902 | 0.46x | 15 MB |

**Write, feature by feature**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `GpkgLayer::insert()` | 2.665 (5,000 rows, 1 run) | 1,876 | 0.004x | 7 MB |
| GDAL | `OGR_L_CreateFeature()` | 2.339 | 427,453 | 1.00x | 209 MB |
| GDAL | `OGR_L_CreateFeature()`, `SPATIAL_INDEX=NO` | 0.896 | 1,116,574 | 2.61x | 173 MB |
| geopackage | `Layer::write_all()` | 1.181 | 846,667 | 1.98x | 273 MB |
| — | plain `rusqlite`, one transaction, R-tree triggers | 12.030 | 83,122 | 0.19x | 130 MB |
| — | plain `rusqlite`, one transaction, no R-tree (floor) | 0.567 | 1,762,329 | 4.12x | 129 MB |

**Write, from Arrow record batches**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `ArrowGpkgWriter` | 2.870 (5,000 rows, 1 run) | 1,742 | 0.004x | 6 MB |
| GDAL | `OGR_L_WriteArrowBatch()` | 2.262 | 442,184 | 1.00x | 155 MB |
| geopackage | `Layer::write_arrow()` | 1.169 | 855,068 | 1.93x | 166 MB |

### Polygons: 500,000 rows, 215 MB

**Read, feature by feature**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `GpkgLayer::features()` | 0.349 | 1,433,694 | 0.71x | 267 MB |
| rusqlite-gpkg | `GpkgLayer::features_batch(65536)` | 0.481 | 1,039,506 | 0.52x | 41 MB |
| rusqlite-gpkg | `GpkgLayer::features_batch(1000)` | 9.446 | 52,935 | 0.026x | 8 MB |
| GDAL | `OGR_L_GetNextFeature()` | 0.248 | 2,013,831 | 1.00x | 43 MB |
| geopackage | `Layer::features()` | 0.349 | 1,432,574 | 0.71x | 336 MB |
| geopackage | `Layer::cursor()` | 0.202 | 2,479,759 | 1.23x | 8 MB |
| — | plain `rusqlite` (floor) | 0.161 | 3,109,540 | 1.54x | 7 MB |

**Read, as Arrow record batches**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `ArrowGpkgReader` | 0.316 | 1,581,065 | 0.19x | 30 MB |
| GDAL | `OGR_L_GetArrowStream()` | 0.061 | 8,194,975 | 1.00x | 269 MB |
| geopackage | `Layer::read_arrow()` | 0.049 | 10,182,677 | 1.24x | 184 MB |
| geopackage | `Layer::read_arrow()`, 1 thread | 0.114 | 4,377,996 | 0.53x | 51 MB |

**Write, feature by feature**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `GpkgLayer::insert()` | 2.709 (5,000 rows, 1 run) | 1,845 | 0.004x | 10 MB |
| GDAL | `OGR_L_CreateFeature()` | 1.205 | 415,066 | 1.00x | 302 MB |
| GDAL | `OGR_L_CreateFeature()`, `SPATIAL_INDEX=NO` | 0.619 | 807,557 | 1.95x | 283 MB |
| geopackage | `Layer::write_all()` | 0.791 | 632,074 | 1.52x | 277 MB |
| — | plain `rusqlite`, one transaction, R-tree triggers | 6.141 | 81,419 | 0.20x | 305 MB |
| — | plain `rusqlite`, one transaction, no R-tree (floor) | 0.471 | 1,061,591 | 2.56x | 305 MB |

**Write, from Arrow record batches**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `ArrowGpkgWriter` | 2.913 (5,000 rows, 1 run) | 1,716 | 0.004x | 10 MB |
| GDAL | `OGR_L_WriteArrowBatch()` | 1.138 | 439,555 | 1.00x | 257 MB |
| geopackage | `Layer::write_arrow()` | 0.746 | 670,673 | 1.53x | 202 MB |

## What the numbers say

Where `rusqlite-gpkg` loses time, most important first:

1. **Writes commit every row.** `GpkgLayer::insert()` and `ArrowGpkgWriter`
   write 1,700 to 1,900 rows per second, more than 200 times slower than GDAL.
   The same inserts in one transaction run at about 82,000 rows per second
   (the "plain `rusqlite`, one transaction, R-tree triggers" row).
2. **The R-tree is updated row by row.** In one transaction, the triggers still
   make the load 13 to 21 times slower (compare the two plain `rusqlite`
   rows), and 5 times slower than GDAL. GDAL and `geopackage` insert with
   the triggers off and build the R-tree afterwards.
3. **`features_batch()` pages with `LIMIT ... OFFSET`.** SQLite steps over the
   skipped rows for every batch, so the time grows with the square of the
   number of rows: with batches of 1,000 rows, a million points take 10 s
   instead of 0.5 s. Even with batches of 65,536 rows it is slower than
   `features()`.
4. **`ArrowGpkgReader` is 5 to 6 times slower than GDAL**, and almost 3 times
   slower than `geopackage` on a single thread. It shares the `OFFSET` paging
   and copies every value into a `rusqlite::types::Value` before appending it
   to a builder.
5. **`features()` reaches about 70% of GDAL's speed**, and under half of the
   floor's. It allocates the geometry, every `Value`, and the whole result
   `Vec`; `geopackage`'s materialising `Layer::features()` is in the same
   place, while its streaming `Layer::cursor()` is faster than GDAL.
