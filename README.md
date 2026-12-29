# rusqlite-gpkg

[![](https://img.shields.io/github/actions/workflow/status/yutannihilation/rusqlite-gpkg/test.yml?style=flat-square&logo=github)](https://github.com/yutannihilation/rusqlite-gpkg/actions/workflows/test.yml)
[![](https://img.shields.io/crates/v/rusqlite-gpkg.svg?style=flat-square&logo=rust)](https://crates.io/crates/rusqlite-gpkg)
[![](https://img.shields.io/docsrs/rusqlite-gpkg.svg?style=flat-square&logo=docsdotrs)](https://docs.rs/rusqlite-gpkg/latest/)

GeoPackage reader/writer built on top of [rusqlite](https://crates.io/crates/rusqlite).

## Web Demo

A simple GitHub Pages demo is available that generates `.gpkg` files in the
browser using a Web Worker + OPFS: a vector one (random points) and a raster one
(the Mandelbrot set as a tile pyramid, which you can explore on the page).

https://yutannihilation.github.io/rusqlite-gpkg/

See `web/README.md` for implementation details and design notes.

## Overview

`rusqlite-gpkg` provides a small API around the main GeoPackage concepts:

**Feature layers** (spatial data with geometry):
- `Gpkg` represents the GeoPackage connection.
- `GpkgLayer` represents a single feature layer (table with geometry column).
- `GpkgFeature` represents a single feature (row with geometry + properties).

**Attribute tables** (non-spatial tabular data, no geometry):
- `GpkgAttributeTable` represents a single attribute table.
- `GpkgAttributeRow` represents a single row (properties only).

**Tile pyramids** (raster data as image tiles):
- `GpkgTilePyramid` represents a single tile pyramid (table of PNG, JPEG, or WebP tiles).
- `GpkgTile` represents a single tile (encoded image bytes with format and dimension helpers).
- `TileMatrixSet` and `TileMatrix` describe its extent and zoom levels.

`Value` represents a single property value in feature layers and attribute tables.

Apache Arrow support is available behind the `arrow` feature flag, and tile
image decoding/encoding is available behind the `image` feature flag.

The sections below show the main usage, and complete programs are at the bottom
of this README. See the [documentation](https://docs.rs/rusqlite-gpkg/latest/)
for the details.

### Browser usage

Web environments cannot access files directly. On `wasm32-unknown-unknown`,
`Gpkg::open_with_writer()` forwards the writes to the GeoPackage file to a
writer you provide (for example, a wrapper around an OPFS
`FileSystemSyncAccessHandle`). It has to implement `std::io::Write`,
`std::io::Seek`, and `rusqlite_gpkg::SetLen`. See [`web/`](./web) for a complete
example.

```rs
let gpkg = Gpkg::open_with_writer("demo.gpkg", opfs_writer)?;
// ... write layers/features ...
```

Note that this also keeps a full copy of the database in memory, because SQLite
reads it back and the writer cannot be read. It is freed, and the writer is
dropped, when the `Gpkg` and its layers and tables are all dropped.

If you prefer a storage-agnostic flow, serialize a GeoPackage to bytes with
`to_bytes()` and load it back with `from_bytes()`:

```rs
let gpkg = Gpkg::open_in_memory()?;
// ... write layers/features ...
let bytes = gpkg.to_bytes()?; // store bytes in IndexedDB, send over network, etc.

let restored = Gpkg::from_bytes(&bytes)?;
```

### Gpkg

`Gpkg` represents the GeoPackage connection and is the entry point for almost all
operations. There are multiple ways to open it:

- `Gpkg::open_read_only(path)`: open an existing file without write access.
- `Gpkg::open(path)`: open a new or existing file for read/write.
- `Gpkg::open_in_memory()`: create a transient in-memory GeoPackage.

From a `Gpkg`, you can discover or create content:

| | List | Get | Create |
|:--|:--|:--|:--|
| Feature layers | `list_layers()` | `get_layer(name)` | `create_layer(...)` |
| Attribute tables | `list_attribute_tables()` | `get_attribute_table(name)` | `create_attribute_table(...)` |
| Tile pyramids | `list_tile_pyramids()` | `get_tile_pyramid(name)` | `create_tile_pyramid(...)` |

Layers and attribute tables defined as SQL views are not supported.

```rs
use rusqlite_gpkg::Gpkg;

let gpkg = Gpkg::open_read_only("data/example.gpkg")?;
let layers = gpkg.list_layers()?;
let layer = gpkg.get_layer(&layers[0])?;
```

### GpkgLayer

`GpkgLayer` represents a single feature table. You typically get it from
`Gpkg::get_layer` (for existing data) or `Gpkg::create_layer` (for new data).

#### Reading features

```rs
// All the features at once, as a `Vec<GpkgFeature>`
for feature in layer.features()? {
    let _id = feature.id();
    let _geom = feature.geometry()?;
}

// In batches, to limit the peak memory
for batch in layer.features_batch(100)? {
    for feature in batch? {
        // ...
    }
}

// Only the features whose bounding box intersects [min_x, min_y, max_x, max_y],
// found through the R-tree spatial index
for feature in layer.features_in_bbox([139.0, 35.0, 140.0, 36.0])? {
    // ...
}

// Only some of the property columns
for feature in layer.select_columns(&["name"])?.features()? {
    // ...
}

let count = layer.feature_count()?;
if let Some([min_x, min_y, max_x, max_y]) = layer.extent()? {
    println!("{count} features in {min_x} {min_y} {max_x} {max_y}");
}
```

If you look at each feature only once, use `for_each_feature()`. It passes a
`GpkgFeatureRef`, which borrows from the current row, so nothing is allocated
per feature and a property is only read when you ask for it.

```rs
let mut sum = 0.0;
layer.for_each_feature(|feature| {
    let _geom = feature.geometry()?;
    let _name: &str = feature.property("name")?.try_into()?;
    let value: f64 = feature.property("value")?.try_into()?;
    sum += value;
    Ok(())
})?;
```

#### Writing features

```rs
use geo_types::Point;
use rusqlite_gpkg::{ColumnSpec, ColumnType, DimensionSpec, Gpkg, params};

let gpkg = Gpkg::open("data/new.gpkg")?;
let columns = vec![
    ColumnSpec { name: "name".to_string(), column_type: ColumnType::Varchar },
    ColumnSpec { name: "value".to_string(), column_type: ColumnType::Integer },
];
let layer = gpkg.create_layer(
    "points",
    "geom",
    wkb::reader::GeometryType::Point,
    DimensionSpec::xy(),
    4326,
    &columns,
)?;

// `insert()` returns the ID of the new feature, which `update()` and `delete()` take.
let id = layer.insert(Point::new(1.0, 2.0), params!["alpha", 7_i64])?;
layer.update(Point::new(3.0, 4.0), params!["beta", 8_i64], id)?;
layer.delete(id)?;
```

The geometry can be anything that implements `geo_traits::GeometryTrait<T = f64>`,
such as the types of `geo_types` and a parsed `wkt::Wkt`, or an `Option` of one;
`None` is written as a NULL geometry. It must be of the type and the dimension
of the layer. To mix them, create the layer with `GeometryTypeSpec::Any`, or
with optional Z and M (`DimensionSpec::from_zm(2, 2)?`).

The `params!` macro is for a fixed list of property values. It converts `None`
to SQL `NULL`. For a list that is built at run time, pass an iterator of
`&Value`.

```rs
// `None` alone needs a type annotation.
layer.insert(None::<Point>, params![Some("gamma"), None::<i64>])?;

let values = vec![Value::from("delta"), Value::from(9_i64)];
layer.insert(Point::new(5.0, 6.0), values.iter())?;
```

To write many features, wrap the writes in `bulk_write()`. They become one
transaction, and the R-tree spatial index is built once at the end, which is
several times faster. If the closure returns an error, everything is rolled
back. [`docs/rtree.md`](./docs/rtree.md) explains how this works.

```rs
layer.bulk_write(|| {
    for (i, point) in points.iter().enumerate() {
        layer.insert(*point, params![format!("point {i}"), i as i64])?;
    }
    Ok(())
})?;
```

### GpkgFeature

`GpkgFeature` represents one row in a layer. It provides the primary key
(`id()`), the geometry (`geometry()`), and the properties (`property(name)`).
The geometry is returned as a `wkb::reader::Wkb`, which you can inspect or
convert to WKT for display.

```rs
use wkt::to_wkt::write_geometry;

let features = layer.features()?;
let feature = features.first().expect("feature");
let id = feature.id();
let geom = feature.geometry()?;
let mut wkt = String::new();
write_geometry(&mut wkt, &geom)?;
println!("{id}: {wkt}");
```

### Value

`Value` is the crate's owned dynamic value used for feature properties. It
mirrors SQLite's dynamic typing (null, integer, real, text, blob). Convert it
with `try_into()`, or match on it directly.

```rs
let name: String = feature.property("name").ok_or("missing name")?.try_into()?;

// `NULL` is an error, unless you convert to an `Option`.
let value: Option<i64> = feature.property("value").ok_or("missing value")?.try_into()?;

// `property_ref()` returns a `&Value` instead of a clone. A text converts to a `&str`.
let name: &str = feature.property_ref("name").ok_or("missing name")?.try_into()?;
```

### GpkgAttributeTable

`GpkgAttributeTable` represents a non-spatial table (no geometry column). The
API mirrors `GpkgLayer` but without geometry arguments.

```rs
use rusqlite_gpkg::{ColumnSpec, ColumnType, Gpkg, params};

let gpkg = Gpkg::open_in_memory()?;
let columns = vec![
    ColumnSpec { name: "name".to_string(), column_type: ColumnType::Varchar },
    ColumnSpec { name: "value".to_string(), column_type: ColumnType::Integer },
];
let table = gpkg.create_attribute_table("observations", &columns)?;

table.insert(params!["alpha", 7_i64])?;
table.insert(params!["beta", 9_i64])?;

let rows = table.rows()?;
let name: String = rows[0].property("name").ok_or("missing name")?.try_into()?;
assert_eq!(name, "alpha");
```

### GpkgTilePyramid

`GpkgTilePyramid` represents raster data stored as image tiles at one or more
zoom levels. Tiles are stored and returned as encoded images (PNG, JPEG, or
WebP). Enable the optional `image` feature to read and write
`image::DynamicImage` values directly. The Tiled Gridded Coverage Data extension
(elevation and other measured values) is not supported yet.

A `TileMatrixSet` defines the spatial reference system, the bounding box, and
the zoom levels. A tile is addressed by `(zoom_level, tile_column, tile_row)`,
counted from the upper-left corner.

```rs
use rusqlite_gpkg::{Gpkg, TileMatrixSet};

let gpkg = Gpkg::open_in_memory()?;

// A 512 x 512 pixel image in EPSG:4326, split into four 256 x 256 tiles.
let extent = [139.0, 35.0, 140.0, 36.0];
let tile_matrix_set = TileMatrixSet::for_raster(4326, extent, (512, 512), 256)?;
let pyramid = gpkg.create_tile_pyramid("imagery", &tile_matrix_set)?;
pyramid.set_extent(extent)?;

// The highest zoom level (1 here) has the image's own resolution.
// Zoom level 0 is a single tile, for an overview.
let png: Vec<u8> = std::fs::read("tile_0_0.png")?; // a 256 x 256 PNG image
pyramid.put_tile(1, 0, 0, &png)?;

let tile = pyramid.tile(1, 0, 0)?.expect("tile exists");
assert_eq!(tile.data(), png.as_slice());
assert_eq!(pyramid.tile(1, 1, 1)?, None);
```

`TileMatrixSet::for_raster()` lays out the zoom levels the way GDAL does. For
web map tiles (XYZ tiles, MBTiles), use
`TileMatrixSet::web_mercator(zoom_levels, tile_size)`; its SRS, EPSG:3857, has
to be registered with `register_srs()` first.

## Benchmarks

[`benchmarks/`](./benchmarks) compares the vector read and write speed with GDAL
and other GeoPackage implementations.

## Disclaimer

Most of the implementation is coded by Codex, while the primary idea is based on my own work in <https://github.com/yutannihilation/duckdb-ext-st-read-multi/pulls>. This probably requires more testing against real data; feedback is welcome!

## Prior Work

- https://github.com/cjriley9/gpkg-rs

## Example

### Reader

```rs
use rusqlite_gpkg::{Gpkg, Value};
use wkt::to_wkt::write_geometry;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let gpkg = Gpkg::open_read_only("data.gpkg")?;
    for layer_name in gpkg.list_layers()? {
        let layer = gpkg.get_layer(&layer_name)?;
        for feature in layer.features()? {
            let geom = feature.geometry()?;
            let mut wkt = String::new();
            write_geometry(&mut wkt, &geom)?;
            println!("{layer_name}: {wkt}");

            for column in layer.property_columns() {
                let value = feature.property(&column.name).unwrap_or(Value::Null);
                println!("  {} = {:?}", column.name, value);
            }
        }
    }
    Ok(())
}
```

### Writer

```rs
use geo_types::Point;
use rusqlite_gpkg::{ColumnSpec, ColumnType, DimensionSpec, Gpkg, params};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let gpkg = Gpkg::open("data.gpkg")?;

    let columns = vec![
        ColumnSpec {
            name: "name".to_string(),
            column_type: ColumnType::Varchar,
        },
        ColumnSpec {
            name: "value".to_string(),
            column_type: ColumnType::Integer,
        },
    ];

    let layer = gpkg.create_layer(
        "points",
        "geom",
        wkb::reader::GeometryType::Point,
        DimensionSpec::xy(),
        4326,
        &columns,
    )?;

    layer.insert(Point::new(1.0, 2.0), params!["alpha", 7_i64])?;

    Ok(())
}
```

### Arrow reader

```rs
use rusqlite_gpkg::{ArrowGpkgReader, Gpkg};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let gpkg = Gpkg::open_read_only("data/example.gpkg")?;
    // The batch size is 1024 rows.
    for batch in ArrowGpkgReader::new(&gpkg, "points", 1024)? {
        let batch = batch?;
        println!("rows = {}", batch.num_rows());
    }
    Ok(())
}
```

The first column is the primary key (usually `fid`), and the last one is the
geometry, as WKB with the GeoArrow extension type `geoarrow.wkb`. A `DATE`
column is a `Date32`, and a `DATETIME` column is a
`Timestamp(Microsecond, "UTC")`.

```rs
use geoarrow_array::GeoArrowArrayAccessor;
use geoarrow_array::array::WkbArray;

let geom_index = batch.num_columns() - 1;
let schema = batch.schema();
let geom_field = schema.field(geom_index);
let geom_array = WkbArray::try_from((batch.column(geom_index).as_ref(), geom_field))?;

// Access raw WKB bytes from the geometry column.
let wkb = geom_array.value(0)?;
let _bytes: &[u8] = wkb.buf();
```

### Arrow writer

`ArrowGpkgWriter` creates a new layer from the schema of the first batch. The
geometry column is the one with a GeoArrow extension type (WKB or a native
type), and the `srs_id` of the layer is taken from its CRS. If the batches have
the primary key column that `ArrowGpkgReader` returns, the IDs are kept.

```rs
let mut writer = ArrowGpkgWriter::new(&gpkg, "my_layer")?;
writer.write(&batch)?;
```

To write many rows, pass all the batches to `write_all()` as a
`RecordBatchReader`. They are written in one transaction, and the spatial index
is built once at the end, which is several times faster. This is, for example,
how to copy a layer to another file:

```rs
let reader = ArrowGpkgReader::new(&source, "points", 65_536)?;
ArrowGpkgWriter::new(&destination, "points")?.write_all(reader)?;
```

> [!WARNING]
> When the writer registers a new SRS, it stores WKT2 in the
> `definition_12_063` column of `gpkg_spatial_ref_sys` (the `gpkg_crs_wkt`
> extension), and sets the `definition` column to `"undefined"`, because we
> don't have a WKT1 source for arbitrary EPSG codes. Some GeoPackage consumers
> may expect a proper WKT1 definition there.

### Arrow attribute table reader/writer

`ArrowGpkgAttributeReader` and `ArrowGpkgAttributeWriter` do the same for
attribute tables.

```rs
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use rusqlite_gpkg::{ArrowGpkgAttributeReader, ArrowGpkgAttributeWriter, Gpkg};
use std::sync::Arc;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let gpkg = Gpkg::open_in_memory()?;

    let batch = RecordBatch::try_from_iter([
        ("name", Arc::new(StringArray::from(vec!["alpha", "beta"])) as ArrayRef),
        ("value", Arc::new(Int64Array::from(vec![10, 20])) as ArrayRef),
    ])?;

    let mut writer = ArrowGpkgAttributeWriter::new(&gpkg, "observations")?;
    writer.write(&batch)?;

    for batch in ArrowGpkgAttributeReader::new(&gpkg, "observations", 1024)? {
        let batch = batch?;
        println!("rows = {}", batch.num_rows());
    }

    Ok(())
}
```
