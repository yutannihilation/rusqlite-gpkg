//! Benchmark runner for the `geopackage` crate.

use bench_common::{
    ARROW_BATCH_ROWS, Args, COLUMNS, Checksum, GEOMETRY_COLUMN, Kind, LAYER_NAME, SRS_ID,
    coord_sum, geo_geometry, measure_read, measure_write, record_batches, rows, written,
};
use geopackage::arrow::ArrowReadOptions;
use geopackage::core::types::{ColumnType, GeometryType};
use geopackage::{
    BulkIndexOptions, ColumnSpec, Feature, GeoPackage, GeometrySpec, NewFeature,
    TableSchemaBuilder, Value, ValueRef,
};

fn main() {
    let args = Args::parse();
    match args.case.as_str() {
        "read-features" => measure_read(&args, || read_features(&args.path)),
        "read-cursor" => measure_read(&args, || read_cursor(&args.path)),
        "read-arrow" => measure_read(&args, || read_arrow(&args.path, 0)),
        "read-arrow-1-thread" => measure_read(&args, || read_arrow(&args.path, 1)),
        "write-all" => measure_write(
            &args,
            || native_rows(args.kind, args.n),
            |rows| write_all(&args.path, args.kind, std::mem::take(rows), Commit::Once),
        ),
        "write-all-commit-each" => measure_write(
            &args,
            || native_rows(args.kind, args.n),
            |rows| {
                let rows = std::mem::take(rows);
                write_all(&args.path, args.kind, rows, Commit::Every(1))
            },
        ),
        "write-arrow" => measure_write(
            &args,
            || record_batches(args.kind, args.n),
            |batches| write_arrow(&args.path, std::mem::take(batches), Commit::Once),
        ),
        "write-arrow-commit-each" => measure_write(
            &args,
            || record_batches(args.kind, args.n),
            |batches| {
                let batches = std::mem::take(batches);
                write_arrow(&args.path, batches, Commit::Every(ARROW_BATCH_ROWS))
            },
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
    // The value columns are in the order of the layer: num, value, name.
    match [feature.get(0), feature.get(1), feature.get(2)] {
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

/// When to commit.
#[derive(Clone, Copy)]
enum Commit {
    /// Once, after all the rows.
    Once,
    /// After every this many rows.
    Every(usize),
}

impl Commit {
    /// The `batch_size` and the options that make the crate commit like this.
    ///
    /// A write of 10,000 rows or more is one transaction by default, whatever
    /// the `batch_size`, because it builds the spatial index in bulk. So,
    /// committing in between needs `never_bulk()`.
    fn options(self) -> (usize, BulkIndexOptions) {
        match self {
            Commit::Once => (0, BulkIndexOptions::default()),
            Commit::Every(rows) => (rows, BulkIndexOptions::never_bulk()),
        }
    }
}

/// The dataset as the values `Layer::write_all()` takes.
fn native_rows(kind: Kind, n: usize) -> Vec<NewFeature<geo_types::Geometry>> {
    rows(kind, n)
        .map(|row| {
            let geometry = geo_geometry(kind, &row.coords);
            let values = vec![
                Value::Integer(row.num),
                Value::Float(row.value),
                Value::Text(row.name),
            ];
            NewFeature::new(geometry, values)
        })
        .collect()
}

fn write_all(
    path: &str,
    kind: Kind,
    rows: Vec<NewFeature<geo_types::Geometry>>,
    commit: Commit,
) -> Checksum {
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
    let (batch_size, options) = commit.options();
    layer
        .write_all_with(rows, batch_size, options)
        .expect("write_all");
    drop(layer);
    gpkg.close().expect("close");
    written(n)
}

fn write_arrow(path: &str, batches: Vec<arrow_array::RecordBatch>, commit: Commit) -> Checksum {
    let n = batches.iter().map(|batch| batch.num_rows()).sum();
    let gpkg = GeoPackage::create(path).expect("create");
    let layer = gpkg
        .create_layer(
            &TableSchemaBuilder::new(LAYER_NAME)
                .from_arrow_schema(&bench_common::arrow_schema())
                .expect("schema"),
        )
        .expect("create_layer");
    let (batch_size, options) = commit.options();
    layer
        .write_arrow_with(batches.into_iter().map(Ok), batch_size, options)
        .expect("write_arrow");
    drop(layer);
    gpkg.close().expect("close");
    written(n)
}
