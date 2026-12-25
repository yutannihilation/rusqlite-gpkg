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
  geometries, `OGRGeometry`) before the clock starts.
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
  recommends for bulk loads. `rusqlite-gpkg` has no transaction API, so every
  row is a transaction of its own. These cases are run with fewer rows, as
  noted in the tables; their rate does not depend on the number of rows.
- **Spatial index.** All three create an R-tree by default. GDAL and
  `geopackage` build it in bulk after the rows are in; `rusqlite-gpkg` updates
  it by triggers, row by row.

## Results

Run on a 4-vCPU cloud VM, so differences of several percent between runs are
noise. `rusqlite-gpkg` at commit `fd526ee`, `geopackage` 0.15.0, Rust 1.97.0.

GDAL 3.13.4, Linux-6.18.44-fc-v5705-x86_64-with-glibc2.39; Intel(R) Xeon(R) Processor @ 2.30GHz, 4 CPUs. Median of 5 runs (reads: after one warm-up run).

### Points: 1,000,000 rows, 123 MB

**Read, feature by feature**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `GpkgLayer::features()` | 0.509 | 1,965,252 | 0.62x | 251 MB |
| rusqlite-gpkg | `GpkgLayer::features_batch(65536)` | 0.738 | 1,354,325 | 0.43x | 23 MB |
| rusqlite-gpkg | `GpkgLayer::features_batch(1000)` | 14.339 | 69,739 | 0.022x | 8 MB |
| GDAL | `OGR_L_GetNextFeature()` | 0.315 | 3,169,808 | 1.00x | 59 MB |
| geopackage | `Layer::features()` | 0.644 | 1,552,107 | 0.49x | 265 MB |
| geopackage | `Layer::cursor()` | 0.343 | 2,918,426 | 0.92x | 8 MB |
| — | plain `rusqlite` (floor) | 0.197 | 5,067,859 | 1.60x | 7 MB |

**Read, as Arrow record batches**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `ArrowGpkgReader` | 0.463 | 2,161,737 | 0.16x | 12 MB |
| GDAL | `OGR_L_GetArrowStream()` | 0.074 | 13,561,713 | 1.00x | 116 MB |
| geopackage | `Layer::read_arrow()` | 0.078 | 12,788,787 | 0.94x | 42 MB |
| geopackage | `Layer::read_arrow()`, 1 thread | 0.158 | 6,326,431 | 0.47x | 15 MB |

**Write, feature by feature**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `GpkgLayer::insert()` | 2.501 (5,000 rows) | 1,999 | 0.005x | 7 MB |
| GDAL | `OGR_L_CreateFeature()` | 2.713 | 368,562 | 1.00x | 224 MB |
| GDAL | `OGR_L_CreateFeature()`, `SPATIAL_INDEX=NO` | 0.893 | 1,119,940 | 3.04x | 188 MB |
| geopackage | `Layer::write_all()` | 1.282 | 779,773 | 2.12x | 273 MB |
| — | plain `rusqlite`, one transaction, R-tree triggers | 13.742 | 72,771 | 0.20x | 130 MB |
| — | plain `rusqlite`, one transaction, no R-tree (floor) | 0.600 | 1,666,047 | 4.52x | 129 MB |

**Write, from Arrow record batches**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `ArrowGpkgWriter` | 2.855 (5,000 rows) | 1,751 | 0.005x | 6 MB |
| GDAL | `OGR_L_WriteArrowBatch()` | 2.709 | 369,095 | 1.00x | 174 MB |
| geopackage | `Layer::write_arrow()` | 1.281 | 780,871 | 2.12x | 178 MB |

### Polygons: 500,000 rows, 215 MB

**Read, feature by feature**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `GpkgLayer::features()` | 0.393 | 1,273,297 | 0.67x | 267 MB |
| rusqlite-gpkg | `GpkgLayer::features_batch(65536)` | 0.565 | 884,201 | 0.47x | 41 MB |
| rusqlite-gpkg | `GpkgLayer::features_batch(1000)` | 12.585 | 39,731 | 0.021x | 8 MB |
| GDAL | `OGR_L_GetNextFeature()` | 0.265 | 1,889,870 | 1.00x | 59 MB |
| geopackage | `Layer::features()` | 0.450 | 1,110,315 | 0.59x | 335 MB |
| geopackage | `Layer::cursor()` | 0.260 | 1,922,315 | 1.02x | 7 MB |
| — | plain `rusqlite` (floor) | 0.175 | 2,860,355 | 1.51x | 7 MB |

**Read, as Arrow record batches**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `ArrowGpkgReader` | 0.391 | 1,279,482 | 0.24x | 30 MB |
| GDAL | `OGR_L_GetArrowStream()` | 0.093 | 5,391,126 | 1.00x | 277 MB |
| geopackage | `Layer::read_arrow()` | 0.063 | 7,939,848 | 1.47x | 184 MB |
| geopackage | `Layer::read_arrow()`, 1 thread | 0.141 | 3,540,575 | 0.66x | 51 MB |

**Write, feature by feature**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `GpkgLayer::insert()` | 3.356 (5,000 rows) | 1,490 | 0.004x | 9 MB |
| GDAL | `OGR_L_CreateFeature()` | 1.410 | 354,702 | 1.00x | 317 MB |
| GDAL | `OGR_L_CreateFeature()`, `SPATIAL_INDEX=NO` | 0.680 | 734,917 | 2.07x | 299 MB |
| geopackage | `Layer::write_all()` | 0.884 | 565,363 | 1.59x | 277 MB |
| — | plain `rusqlite`, one transaction, R-tree triggers | 7.328 | 68,234 | 0.19x | 305 MB |
| — | plain `rusqlite`, one transaction, no R-tree (floor) | 0.586 | 853,151 | 2.41x | 305 MB |

**Write, from Arrow record batches**

| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |
|:--|:--|--:|--:|--:|--:|
| rusqlite-gpkg | `ArrowGpkgWriter` | 3.292 (5,000 rows) | 1,519 | 0.004x | 11 MB |
| GDAL | `OGR_L_WriteArrowBatch()` | 1.318 | 379,235 | 1.00x | 315 MB |
| geopackage | `Layer::write_arrow()` | 0.817 | 611,830 | 1.61x | 252 MB |

## What the numbers say

Where `rusqlite-gpkg` loses time, most important first:

1. **Writes commit every row.** `GpkgLayer::insert()` and `ArrowGpkgWriter`
   write 1,500 to 2,000 rows per second, about 200 times slower than GDAL. The
   same inserts in one transaction run at about 70,000 rows per second (the
   "plain `rusqlite`, one transaction, R-tree triggers" row).
2. **The R-tree is updated row by row.** In one transaction, the triggers still
   make the load 12 to 23 times slower (compare the two plain `rusqlite`
   rows), and 5 times slower than GDAL. GDAL and `geopackage` insert with
   the triggers off and build the R-tree afterwards.
3. **`features_batch()` pages with `LIMIT ... OFFSET`.** SQLite steps over the
   skipped rows for every batch, so the time grows with the square of the
   number of rows: with batches of 1,000 rows, a million points take 14 s
   instead of 0.5 s. Even with batches of 65,536 rows it is slower than
   `features()`.
4. **`ArrowGpkgReader` is 4 to 6 times slower than GDAL**, and almost 3 times
   slower than `geopackage` on a single thread. It shares the `OFFSET` paging and
   copies every value into a `rusqlite::types::Value` before appending it to a
   builder.
5. **`features()` reaches 60 to 70% of GDAL's speed**, and about 40% of the
   floor's. It allocates the geometry, every `Value`, and the whole result
   `Vec`; `geopackage`'s materialising `Layer::features()` is in the same
   place, while its streaming `Layer::cursor()` matches GDAL.
