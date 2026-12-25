//! Benchmark runner for the `geopackage` crate.

use bench_common::{
    ARROW_BATCH_ROWS, Args, COLUMNS, Checksum, GEOMETRY_COLUMN, Kind, LAYER_NAME, SRS_ID,
    coord_sum, measure, record_batches, remove_gpkg, rows, written,
};
use geopackage::arrow::ArrowReadOptions;
use geopackage::core::types::{ColumnType, GeometryType};
use geopackage::{
    ColumnSpec, Feature, GeoPackage, GeometrySpec, NewFeature, TableSchemaBuilder, Value, ValueRef,
};

fn main() {
    let args = Args::parse();
    match args.case.as_str() {
        "read-features" => measure(&args, || (), |()| read_features(&args.path)),
        "read-cursor" => measure(&args, || (), |()| read_cursor(&args.path)),
        "read-arrow" => measure(&args, || (), |()| read_arrow(&args.path, 0)),
        "read-arrow-1-thread" => measure(&args, || (), |()| read_arrow(&args.path, 1)),
        "write-all" => measure(
            &args,
            || {
                remove_gpkg(&args.path);
                native_rows(args.kind, args.n)
            },
            |rows| write_all(&args.path, args.kind, rows),
        ),
        "write-arrow" => measure(
            &args,
            || {
                remove_gpkg(&args.path);
                record_batches(args.kind, args.n)
            },
            |batches| write_arrow(&args.path, batches),
        ),
        other => panic!("unknown case '{other}'"),
    }
}

// ---------------------------------------------------------------------------
// Read
// ---------------------------------------------------------------------------

fn add_feature(checksum: &mut Checksum, feature: &Feature) {
    checksum.rows += 1;
    let geometry = feature.geometry().expect("geometry").expect("non-null");
    checksum.coord_sum += coord_sum(&geometry);
    match COLUMNS.map(|name| feature.value(name)) {
        [
            Some(ValueRef::Integer(num)),
            Some(ValueRef::Float(value)),
            Some(ValueRef::Text(name)),
        ] => {
            checksum.num_sum += num;
            checksum.value_sum += value;
            checksum.name_bytes += name.len() as u64;
        }
        other => panic!("unexpected properties: {other:?}"),
    }
}

/// `Layer::features()`, which materialises the whole layer.
fn read_features(path: &str) -> Checksum {
    let gpkg = GeoPackage::open_read_only(path).expect("open");
    let layer = gpkg.layer(LAYER_NAME).expect("layer");
    let mut checksum = Checksum::default();
    for feature in layer.features().expect("features") {
        add_feature(&mut checksum, &feature.expect("feature"));
    }
    checksum
}

/// `Layer::cursor()`, which holds one row at a time.
fn read_cursor(path: &str) -> Checksum {
    let gpkg = GeoPackage::open_read_only(path).expect("open");
    let layer = gpkg.layer(LAYER_NAME).expect("layer");
    let mut checksum = Checksum::default();
    let mut cursor = layer.cursor().expect("cursor");
    for feature in cursor.features().expect("features") {
        add_feature(&mut checksum, &feature.expect("feature"));
    }
    checksum
}

/// `threads` = 0 is the crate's default: up to four reader threads.
fn read_arrow(path: &str, threads: usize) -> Checksum {
    let gpkg = GeoPackage::open_read_only(path).expect("open");
    let layer = gpkg.layer(LAYER_NAME).expect("layer");
    let options = ArrowReadOptions::with_batch_size(ARROW_BATCH_ROWS).with_threads(threads);
    let mut checksum = Checksum::default();
    for batch in layer.read_arrow(options).expect("read_arrow") {
        checksum.add_arrow_batch(&batch.expect("batch"));
    }
    checksum
}

// ---------------------------------------------------------------------------
// Write
// ---------------------------------------------------------------------------

/// The dataset as the values `Layer::write_all()` takes.
fn native_rows(kind: Kind, n: usize) -> Vec<NewFeature<geo_types::Geometry>> {
    rows(kind, n)
        .map(|row| {
            let geometry = match kind {
                Kind::Points => geo_types::Point::new(row.coords[0][0], row.coords[0][1]).into(),
                Kind::Polygons => geo_types::Polygon::new(
                    row.coords.iter().map(|c| (c[0], c[1])).collect(),
                    vec![],
                )
                .into(),
            };
            let values = vec![
                Value::Integer(row.num),
                Value::Float(row.value),
                Value::Text(row.name),
            ];
            NewFeature::new(geometry, values)
        })
        .collect()
}

fn write_all(path: &str, kind: Kind, rows: Vec<NewFeature<geo_types::Geometry>>) -> Checksum {
    let n = rows.len();
    let geometry_type = match kind {
        Kind::Points => GeometryType::Point,
        Kind::Polygons => GeometryType::Polygon,
    };
    let gpkg = GeoPackage::create(path).expect("create");
    let layer = gpkg
        .create_layer(
            &TableSchemaBuilder::new(LAYER_NAME)
                .column(ColumnSpec::new(COLUMNS[0], ColumnType::Integer))
                .column(ColumnSpec::new(COLUMNS[1], ColumnType::Double))
                .column(ColumnSpec::new(COLUMNS[2], ColumnType::Text(None)))
                .geometry(
                    GeometrySpec::new(geometry_type, SRS_ID as i32).column_name(GEOMETRY_COLUMN),
                ),
        )
        .expect("create_layer");
    // 0: a single transaction.
    layer.write_all(rows, 0).expect("write_all");
    drop(layer);
    gpkg.close().expect("close");
    written(n)
}

fn write_arrow(path: &str, batches: Vec<arrow_array::RecordBatch>) -> Checksum {
    let n = batches.iter().map(|batch| batch.num_rows()).sum();
    let gpkg = GeoPackage::create(path).expect("create");
    let layer = gpkg
        .create_layer(
            &TableSchemaBuilder::new(LAYER_NAME)
                .from_arrow_schema(&bench_common::arrow_schema())
                .expect("schema"),
        )
        .expect("create_layer");
    layer
        .write_arrow(batches.into_iter().map(Ok), 0)
        .expect("write_arrow");
    drop(layer);
    gpkg.close().expect("close");
    written(n)
}
