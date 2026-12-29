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
You can find some example codes in the bottom of this README.

The library focuses on simple, explicit flows. You control how layers are created
and which property columns are present.

### Browser usage

Web environments cannot access files directly. On `wasm32-unknown-unknown`,
`Gpkg::open_with_writer()` forwards the writes to the GeoPackage file to a
writer you provide (for example, a wrapper around an OPFS
`FileSystemSyncAccessHandle`). It has to implement `std::io::Write`,
`std::io::Seek`, and `rusqlite_gpkg::SetLen`. See [`web/`](./web) for a complete
example.

```rs
use rusqlite_gpkg::Gpkg;

let gpkg = Gpkg::open_with_writer("demo.gpkg", opfs_writer)?;
// ... write layers/features ...
# Ok::<(), rusqlite_gpkg::GpkgError>(())
```

Note that this also keeps a full copy of the database in memory, because SQLite
reads it back and the writer cannot be read. So, the memory use grows with the
size of the database, even if the writer stores it in a file.

The writer is dropped, and the memory is freed, when the `Gpkg` and its layers
and tables are all dropped. So, the writer can close the file in its `Drop`.

If you prefer a storage-agnostic flow, serialize a GeoPackage to bytes with
`to_bytes()` and load it back with `from_bytes()`:

```rs
use rusqlite_gpkg::Gpkg;

let gpkg = Gpkg::open_in_memory()?;
// ... write layers/features ...
let bytes = gpkg.to_bytes()?; // store bytes in IndexedDB, send over network, etc.

let restored = Gpkg::from_bytes(&bytes)?;
# Ok::<(), rusqlite_gpkg::GpkgError>(())
```

### Gpkg

`Gpkg` represents the GeoPackage connection and is the entry point for almost all
operations. There are multiple ways to open it:

- `Gpkg::open_read_only(path)`: open an existing file without write access.
- `Gpkg::open(path)`: open a new or existing file for read/write. An empty file is
  initialized as a new GeoPackage.
- `Gpkg::open_in_memory()`: create a transient in-memory GeoPackage.

From a `Gpkg`, you can discover or create content:

Feature layers:
- `list_layers()` returns the feature layer names.
- `get_layer(name)` loads a `GpkgLayer` by name. Layers defined as SQL views are not supported.
- `create_layer(...)` creates a new feature layer and returns a `GpkgLayer`.

Attribute tables:
- `list_attribute_tables()` returns the attribute table names.
- `get_attribute_table(name)` loads a `GpkgAttributeTable` by name. Attribute tables defined as SQL
  views are not supported.
- `create_attribute_table(...)` creates a new attribute table and returns a `GpkgAttributeTable`.

Tile pyramids:
- `list_tile_pyramids()` returns the tile pyramid names.
- `get_tile_pyramid(name)` loads a `GpkgTilePyramid` by name.
- `create_tile_pyramid(...)` creates a new, empty tile pyramid and returns a `GpkgTilePyramid`.

```rs
use rusqlite_gpkg::Gpkg;

let gpkg = Gpkg::open_read_only("data/example.gpkg")?;
let layers = gpkg.list_layers()?;
let layer = gpkg.get_layer(&layers[0])?;
# Ok::<(), rusqlite_gpkg::GpkgError>(())
```

### GpkgLayer

`GpkgLayer` represents a single feature table. You typically get it from
`Gpkg::get_layer` (for existing data) or `Gpkg::create_layer` (for new data).
It exposes the layer schema (geometry column name, property columns) and
methods to iterate, insert, update, or delete features. Insertions and updates accept
any geometry that implements `geo_traits::GeometryTrait<T = f64>`, including
common types from `geo_types` and parsed `wkt::Wkt`.

`GpkgLayer::features()` always allocates a `Vec<GpkgFeature>` for the whole
layer. For large datasets, use `features_batch(batch_size)` to stream features
in chunks and limit peak memory.

If you look at each feature only once (to convert it, to filter it, to sum
something), use `for_each_feature()`. It passes a `GpkgFeatureRef`, which
borrows from the current row instead of owning its data, so nothing is
allocated per feature and a property is only read when you ask for it.

```rs
use geo_types::Point;
use rusqlite_gpkg::{DimensionSpec, ColumnSpec, ColumnType, Gpkg, params};

let gpkg = Gpkg::new("data/new.gpkg")?;
let columns = vec![
    ColumnSpec { name: "name".to_string(), column_type: ColumnType::Varchar },
    ColumnSpec { name: "value".to_string(), column_type: ColumnType::Integer },
];
let layer = gpkg.create_layer(
    "points",
    "geom".to_string(),
    wkb::reader::GeometryType::Point,
    DimensionSpec::xy(),
    4326,
    &columns,
)?;

layer.insert(Point::new(1.0, 2.0), params!["alpha", 7_i64])?;
let count = layer.feature_count()?;
# Ok::<(), rusqlite_gpkg::GpkgError>(())
```

Example of visiting the features without collecting them:

```rs
use rusqlite_gpkg::Gpkg;

let gpkg = Gpkg::open_read_only("data/example.gpkg")?;
let layer = gpkg.get_layer("points")?;
let mut sum = 0.0;
layer.for_each_feature(|feature| {
    let _id = feature.id();
    let _geom = feature.geometry()?;
    // Text and blob values borrow from the row; nothing is copied.
    let _name: &str = feature.property("name")?.try_into()?;
    let value: f64 = feature.property("value")?.try_into()?;
    sum += value;
    Ok(())
})?;
# Ok::<(), rusqlite_gpkg::GpkgError>(())
```

A `GpkgFeatureRef` cannot be kept after the closure returns; call `to_owned()`
on it to get a `GpkgFeature`. The closure returns this crate's `Result`; use
`try_for_each_feature()` if it needs to return an error type of its own.
Do not modify the layer from the closure: the query is still running, so a
feature that the closure inserts can be visited as well, and the iteration may
never finish.

Batch iteration example:

```rs
use rusqlite_gpkg::Gpkg;

let gpkg = Gpkg::open_read_only("data/example.gpkg")?;
let layer = gpkg.get_layer("points")?;
for batch in layer.features_batch(100)? {
    let features = batch?;
    for feature in features {
        let _id = feature.id();
        let _geom = feature.geometry()?;
    }
}
# Ok::<(), rusqlite_gpkg::GpkgError>(())
```

To read only the features in an area, use `features_in_bbox`, which finds them
through the R-tree spatial index. It compares bounding boxes, not shapes.
`feature_count` and `extent` return the number of features and the bounding
box of all of them. (Writes also keep the extent in `gpkg_contents` up to date,
which is for other tools and can be larger.)

```rs
use rusqlite_gpkg::Gpkg;

let gpkg = Gpkg::open_read_only("data/example.gpkg")?;
let layer = gpkg.get_layer("points")?;

// [min_x, min_y, max_x, max_y]
for feature in layer.features_in_bbox([139.0, 35.0, 140.0, 36.0])? {
    let _id = feature.id();
    let _geom = feature.geometry()?;
}

let count = layer.feature_count()?;
if let Some([min_x, min_y, max_x, max_y]) = layer.extent()? {
    println!("{count} features in {min_x} {min_y} {max_x} {max_y}");
}
# Ok::<(), rusqlite_gpkg::GpkgError>(())
```

If you need only some of the properties, select them with `select_columns`. It
returns a `GpkgLayerReader`, which has the same methods for reading features as
the layer. The other columns are not read from the database, which makes a
difference for a layer with many columns or long values. The geometry is always
read, so `&[]` reads the geometry alone.

```rs
use rusqlite_gpkg::Gpkg;

let gpkg = Gpkg::open_read_only("data/example.gpkg")?;
let layer = gpkg.get_layer("points")?;
for feature in layer.select_columns(&["name"])?.features()? {
    let _geom = feature.geometry()?;
    let _name = feature.property("name");
}
# Ok::<(), rusqlite_gpkg::GpkgError>(())
```

`ArrowGpkgReader::new_with_columns()` and
`ArrowGpkgAttributeReader::new_with_columns()` do the same for Arrow.

You might notice the `params!` macro in the example above. It is useful when
you want to pass a fixed list of values.

`params!` accepts `Option<T>` and converts `None` to SQL `NULL`. Because `None`
has no inherent type, you may need to annotate it:

```rs
layer.insert(
    Point::new(0.0, 0.0),
    params![Some(1.0_f64), Option::<i64>::None],
)?;
```

`u64` and `usize` need an explicit conversion, because SQLite stores integers as
`i64`. `Value::try_from()` returns `GpkgError::ValueOutOfRange` for a value above
`i64::MAX`:

```rs
let count = 7_u64;
layer.insert(Point::new(0.0, 0.0), params![1.0_f64, Value::try_from(count)?])?;
```

`insert()` returns the ID of the new feature, which `update()` and `delete()`
take:

```rs
let id = layer.insert(Point::new(0.0, 0.0), params![1.0_f64, 2_i64])?;
layer.update(Point::new(1.0, 1.0), params![1.0_f64, 3_i64], id)?;
layer.delete(id)?;
```

The geometry can be an `Option` as well. `None` is written as a NULL geometry.
Again, `None` alone needs a type annotation:

```rs
for geometry in [Some(Point::new(0.0, 0.0)), None] {
    layer.insert(geometry, params![1.0_f64, 2_i64])?;
}
layer.insert(None::<Point>, params![1.0_f64, 2_i64])?;
```

`GpkgFeature::geometry()` returns `GpkgError::NullGeometryValue` for such a
feature.

The geometry must be of the type and the dimension of the layer. For example, a
`LineString` or a `POINT Z` cannot be written to a layer created with
`GeometryType::Point` and `DimensionSpec::xy()`. To mix them, create the layer with
`GeometryTypeSpec::Any`, or with optional Z and M (`DimensionSpec::from_zm(2, 2)`).

When programmatically constructing parameters, build an iterator of `&Value`
from owned values:

```rs
use rusqlite_gpkg::Value;

fn convert_to_value(input: &str) -> Value {
    Value::from(input)
}

let raw = vec!["alpha", "beta"];
let values: Vec<Value> = raw.iter().map(|v| convert_to_value(v)).collect();
layer.insert(Point::new(1.0, 2.0), values.iter())?;
```

To write many features to one layer, wrap the writes in
`GpkgLayer::bulk_write`. Normally, every `insert` is committed on its own and
updates the R-tree spatial index of the layer. Within `bulk_write`, all the
writes are one transaction, and the index is rebuilt once at the end, which is
several times faster and makes a more compact index. If the closure returns an
error, everything it wrote is rolled back.

```rs
layer.bulk_write(|| {
    for (i, point) in points.iter().enumerate() {
        layer.insert(*point, params![format!("point {i}"), i as i64])?;
    }
    Ok(())
})?;
```

The rebuild covers every feature of the layer and holds about 45 bytes of
memory per feature, so `bulk_write` is for many writes, not for a few changes
to a large layer. `GpkgLayer::rebuild_spatial_index` does the rebuild alone.
[`docs/rtree.md`](./docs/rtree.md) explains, with figures, how the spatial
index works and how `bulk_write` builds it.

### GpkgFeature

`GpkgFeature` represents one row in a layer. You usually obtain it by iterating
`GpkgLayer::features()`. It provides the primary key (`id()`), geometry (`geometry()`),
and property access via `property(name)` returning an owned `Value`. The geometry is returned as a
`wkb::reader::Wkb`, which you can inspect or convert to WKT for display.

```rs
use rusqlite_gpkg::Gpkg;
use wkt::to_wkt::write_geometry;

let gpkg = Gpkg::open_read_only("data/example.gpkg")?;
let layer = gpkg.get_layer("points")?;
let features = layer.features()?;
let feature = features.first().expect("feature");
let id = feature.id();
let geom = feature.geometry()?;
let mut wkt = String::new();
write_geometry(&mut wkt, &geom)?;
let name: String = feature
    .property("name")
    .ok_or("missing name")?
    .try_into()?;
# Ok::<(), rusqlite_gpkg::GpkgError>(())
```

### Value

`Value` is the crate's owned dynamic value used for feature properties. It
mirrors SQLite's dynamic typing (null, integer, real, text, blob) and is
returned by `GpkgFeature::property` as `Option<Value>`. Convert using
`try_into()` or match directly.

```rs
use rusqlite_gpkg::Gpkg;

let gpkg = Gpkg::open_read_only("data/example.gpkg")?;
let layer = gpkg.get_layer("points")?;
let features = layer.features()?;
let feature = features.first().expect("feature");

let name: String = feature.property("name").ok_or("missing name")?.try_into()?;
let active: bool = feature.property("active").ok_or("missing active")?.try_into()?;
# Ok::<(), rusqlite_gpkg::GpkgError>(())
```

`property(name)` clones the value. To read a property without a copy, use
`GpkgFeature::property_ref(name)`, which returns `Option<&Value>`; a text value
converts to `&str`. In a loop over many features, look the position of the
property up once with `GpkgLayer::property_index(name)` and index
`GpkgFeature::properties()` with it, so that the name is not hashed for every
feature:

```rs
use rusqlite_gpkg::Gpkg;

let gpkg = Gpkg::open_read_only("data/example.gpkg")?;
let layer = gpkg.get_layer("points")?;
let name_idx = layer.property_index("name").ok_or("missing name")?;
for feature in layer.features()? {
    let name: &str = (&feature.properties()[name_idx]).try_into()?;
    let active: bool = feature.property_ref("active").ok_or("missing active")?.try_into()?;
}
# Ok::<(), rusqlite_gpkg::GpkgError>(())
```

The conversion above returns an error if the value is `NULL`. If you want to
handle `NULL`, convert to `Option<T>`; `NULL` becomes `None` and non-null values
become `Some(T)`:

```rs
use rusqlite_gpkg::Value;

let value = Value::Null;
let maybe_i64: Option<i64> = value.try_into()?;
assert_eq!(maybe_i64, None);

// Text and blobs can also be borrowed from a `&Value`.
let value = Value::from("alpha");
let maybe_str: Option<&str> = (&value).try_into()?;
assert_eq!(maybe_str, Some("alpha"));
# Ok::<(), rusqlite_gpkg::GpkgError>(())
```

### GpkgAttributeTable

`GpkgAttributeTable` represents a non-spatial table (no geometry column).
It follows the GeoPackage spec Section 2.4 (`data_type = 'attributes'` in
`gpkg_contents`). The API mirrors `GpkgLayer` but without geometry arguments.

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
let name: String = rows[0].property("name").unwrap().try_into()?;
assert_eq!(name, "alpha");
# Ok::<(), rusqlite_gpkg::GpkgError>(())
```

### GpkgTilePyramid

`GpkgTilePyramid` represents raster data stored as image tiles at one or more
zoom levels. It follows the GeoPackage spec Section 2.2 (`data_type = 'tiles'`
in `gpkg_contents`).

Tiles are stored and returned as encoded images (PNG, JPEG, or WebP).
Enable the optional `image` feature to decode and encode `image::DynamicImage`
values directly with `GpkgTilePyramid::put_image()`,
`GpkgTilePyramid::decode_tile()`, and `GpkgTile::decode()`. The Tiled Gridded
Coverage Data extension (elevation and other measured values) is not supported
yet.

A `TileMatrixSet` defines the spatial reference system, the bounding box, and
the zoom levels. A tile is addressed by `(zoom_level, tile_column, tile_row)`,
counted from the upper-left corner. Any tile may be absent.

```rs
use rusqlite_gpkg::{Gpkg, TileMatrixSet};

let gpkg = Gpkg::open_in_memory()?;

// A 512 x 512 pixel image in EPSG:4326, split into four 256 x 256 tiles.
let extent = [139.0, 35.0, 140.0, 36.0];
let tile_matrix_set = TileMatrixSet::for_raster(4326, extent, (512, 512), 256)?;
let pyramid = gpkg.create_tile_pyramid("imagery", &tile_matrix_set)?;
// Record the image's own extent: the bounding box can be larger.
pyramid.set_extent(extent)?;

// The highest zoom level (1 here) has the image's own resolution.
// Zoom level 0 is a single tile, for an overview.
let png: Vec<u8> = std::fs::read("tile_0_0.png").expect("a 256 x 256 PNG image");
pyramid.put_tile(1, 0, 0, &png)?;

let tile = pyramid.tile(1, 0, 0)?.expect("tile exists");
assert_eq!(tile.data(), png.as_slice());
assert_eq!(pyramid.tile(1, 1, 1)?, None);
assert_eq!(pyramid.tile_indices(1)?, vec![(0, 0)]);
assert_eq!(pyramid.tile_bounds(1, 0, 0), Some([139.0, 35.5, 139.5, 36.0]));
# Ok::<(), rusqlite_gpkg::GpkgError>(())
```

`TileMatrixSet::for_raster()` lays out the zoom levels the way GDAL does: the
highest zoom level has the raster's own resolution, and each lower one halves
it, down to a single tile. For web map tiles (XYZ tiles, MBTiles), use
`TileMatrixSet::web_mercator(zoom_levels, tile_size)`; its SRS, EPSG:3857, has
to be registered with `register_srs()` first. For any other layout, fill in the
fields of `TileMatrixSet` and `TileMatrix` yourself.

The bounding box of a `TileMatrixSet` must be as large as the tile matrix of
every zoom level (`matrix_width * tile_width * pixel_x_size` wide; a relative
difference of up to 1e-3 is accepted, as in GDAL's validator), so it is often
larger than the raster itself. `GpkgTilePyramid::set_extent()`
records the true extent, which is what GDAL and QGIS use to clip the tiles.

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
    let gpkg = Gpkg::open("data.gpkg")?;
    for layer_name in gpkg.list_layers()? {
        let layer = gpkg.get_layer(&layer_name)?;
        for feature in layer.features()? {
            let geom = feature.geometry()?;

            // Convert geometry to WKT for display.
            let mut wkt = String::new();
            write_geometry(&mut wkt, &geom)?;
            println!("{layer_name}: {wkt}");

            for column in layer.property_columns() {
                // Property values are returned as `Value`.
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
use rusqlite_gpkg::{DimensionSpec, ColumnSpec, ColumnType, Gpkg, params};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let gpkg = Gpkg::new("data.gpkg")?;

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
        "geom".to_string(),
        wkb::reader::GeometryType::Point,
        DimensionSpec::xy(),
        4326,
        &columns,
    )?;

    // Insert a feature with geometry and property values.
    layer.insert(
        Point::new(1.0, 2.0),    // geometry: You can pass whatever object that implements GeometryTrait
        params!["alpha", 7_i64], // other properties: pass references to Value
    )?;

    Ok(())
}
```

### Arrow reader

```rs
use rusqlite_gpkg::{ArrowGpkgReader, Gpkg};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Open an existing GeoPackage and stream Arrow batches.
    let gpkg = Gpkg::open_read_only("data/example.gpkg")?;
    let mut reader = ArrowGpkgReader::new(&gpkg, "points", 1024)?;
    while let Some(batch) = reader.next() {
        let batch = batch?;
        // Use the Arrow RecordBatch API.
        println!("rows = {}", batch.num_rows());
    }
    Ok(())
}
```

The first column is the primary key (usually `fid`), and the last one is the
geometry. The Arrow writers store this primary key as the `fid` of the new
layer, so a copy keeps the ids. An id can't be written twice, so remove the
column (e.g. `batch.remove_column(0)`) to combine layers whose ids overlap.

A `DATE` column is a `Date32`, and a `DATETIME` column is a
`Timestamp(Microsecond, "UTC")`. The Arrow writers store a `Date32` or a
`Timestamp` column of any unit as `DATE` or `DATETIME`. `DATETIME` is in UTC, so
a timestamp without a time zone is regarded as UTC. The format of GeoPackage has
milliseconds, but microseconds are stored, too, if there are any. To avoid that,
cast the column to milliseconds first. A more precise timestamp is an error.

### Arrow writer

> [!WARNING]
> When the writer auto-registers a non-default SRS (anything other
> than the built-in EPSG:4326), it stores WKT2 in the `definition_12_063`
> column of `gpkg_spatial_ref_sys` (the `gpkg_crs_wkt` extension). The
> `definition` column is set to `"undefined"` because we don't have a WKT1
> source for arbitrary EPSG codes. Some GeoPackage consumers may expect a
> proper WKT1 definition there. An unknown EPSG code is an error, unless it is
> registered with `Gpkg::register_srs()` first.

```rs
use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{Field, Schema};
use rusqlite_gpkg::{ArrowGpkgWriter, Gpkg};
use std::sync::Arc;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let gpkg = Gpkg::open_in_memory()?;

    // Build a RecordBatch with a GeoArrow geometry column (WKB or a native type) and
    // property columns.
    // (The geometry field must carry GeoArrow extension metadata with CRS information
    // so that the writer can derive the EPSG srs_id.)
    let schema = Arc::new(Schema::new(vec![
        Arc::new(geom_field),   // geometry field with GeoArrow metadata
        Arc::new(Field::new("name", arrow_schema::DataType::Utf8, true)),
        Arc::new(Field::new("value", arrow_schema::DataType::Int64, true)),
    ]));
    let batch = RecordBatch::try_new(schema, vec![geom_array, name_array, value_array])?;

    // Write the batch into a new GeoPackage layer.
    let mut writer = ArrowGpkgWriter::new(&gpkg, "my_layer")?;
    writer.write(&batch)?;

    Ok(())
}
```

To write many rows, pass all the batches to `write_all` as a
`RecordBatchReader`. They are written in one transaction, and the spatial index
is built once at the end, as in `GpkgLayer::bulk_write`, which is several times
faster. This is, for example, how to copy a layer to another file:

```rs
let reader = ArrowGpkgReader::new(&source, "points", 65_536)?;
ArrowGpkgWriter::new(&destination, "points")?.write_all(reader)?;
```

### Arrow attribute table reader/writer

```rs
use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{Field, Schema};
use rusqlite_gpkg::{ArrowGpkgAttributeReader, ArrowGpkgAttributeWriter, Gpkg};
use std::sync::Arc;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let gpkg = Gpkg::open_in_memory()?;

    // Build a RecordBatch without any geometry column.
    let schema = Arc::new(Schema::new(vec![
        Arc::new(Field::new("name", arrow_schema::DataType::Utf8, true)),
        Arc::new(Field::new("value", arrow_schema::DataType::Int64, true)),
    ]));
    let name_array = Arc::new(StringArray::from(vec!["alpha", "beta"]));
    let value_array = Arc::new(Int64Array::from(vec![10, 20]));
    let batch = RecordBatch::try_new(schema, vec![name_array, value_array])?;

    // Write into a new attribute table.
    let mut writer = ArrowGpkgAttributeWriter::new(&gpkg, "observations")?;
    writer.write(&batch)?;

    // Read back.
    let mut reader = ArrowGpkgAttributeReader::new(&gpkg, "observations", 1024)?;
    while let Some(batch) = reader.next() {
        let batch = batch?;
        println!("rows = {}", batch.num_rows());
    }

    Ok(())
}
```

### Arrow geometry handling

```rs
use geoarrow_array::array::WkbArray;
use geoarrow_array::GeoArrowArrayAccessor;
use rusqlite_gpkg::{ArrowGpkgReader, Gpkg};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let gpkg = Gpkg::open_read_only("data/example.gpkg")?;
    let mut reader = ArrowGpkgReader::new(&gpkg, "points", 256)?;
    if let Some(batch) = reader.next() {
        let batch = batch?;
        let geom_index = batch.num_columns() - 1;
        let schema = batch.schema();
        let geom_field = schema.field(geom_index).as_ref();
        let geom_array =
            WkbArray::try_from((batch.column(geom_index).as_ref(), geom_field))?;

        // Access raw WKB bytes from the geometry column.
        let wkb = geom_array.value(0)?;
        let _bytes: &[u8] = wkb.buf();
    }
    Ok(())
}
```
