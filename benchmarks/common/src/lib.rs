//! Things every benchmark runner shares: the synthetic datasets, the checksum
//! that proves a runner really read the data, and the timing loop.
//!
//! This crate must not link SQLite, so that each runner measures the SQLite
//! build its own implementation ships with.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use arrow_array::builder::BinaryBuilder;
use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};

pub const LAYER_NAME: &str = "bench";
pub const GEOMETRY_COLUMN: &str = "geom";
/// Property columns, in order: INTEGER, DOUBLE, TEXT.
pub const COLUMNS: [&str; 3] = ["num", "value", "name"];
pub const SRS_ID: u32 = 4326;
/// Vertices per polygon ring, including the closing one.
pub const RING_LEN: usize = 17;
/// Rows per Arrow record batch (GDAL's default for `MAX_FEATURES_IN_BATCH`).
pub const ARROW_BATCH_ROWS: usize = 65_536;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// One XY point per feature.
    Points,
    /// One polygon with a single ring of [`RING_LEN`] vertices per feature.
    Polygons,
}

impl Kind {
    pub fn parse(s: &str) -> Kind {
        match s {
            "points" => Kind::Points,
            "polygons" => Kind::Polygons,
            other => panic!("unknown dataset '{other}' (expected points or polygons)"),
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Kind::Points => "points",
            Kind::Polygons => "polygons",
        }
    }
}

/// One feature of a synthetic dataset.
pub struct Row {
    /// The point (one element) or the closed polygon ring.
    pub coords: Vec<[f64; 2]>,
    pub num: i64,
    pub value: f64,
    pub name: String,
}

/// SplitMix64. The datasets must be the same for every runner and every run.
struct Rng(u64);

impl Rng {
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_1EB5);
        z ^ (z >> 31)
    }

    /// Uniform in [0, 1).
    fn next_f64(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 / (1u64 << 53) as f64
    }
}

const NAMES: [&str; 8] = [
    "alpha", "bravo", "charlie", "delta", "echo", "foxtrot", "golf", "hotel",
];

/// Generate the `n` features of a dataset.
pub fn rows(kind: Kind, n: usize) -> impl Iterator<Item = Row> {
    let mut rng = Rng(0x5EED);
    (0..n).map(move |i| {
        let x = rng.next_f64() * 360.0 - 180.0;
        let y = rng.next_f64() * 170.0 - 85.0;
        let coords = match kind {
            Kind::Points => vec![[x, y]],
            Kind::Polygons => {
                let radius = 0.001 + rng.next_f64() * 0.01;
                let mut ring: Vec<[f64; 2]> = (0..RING_LEN - 1)
                    .map(|k| {
                        let angle = k as f64 / (RING_LEN - 1) as f64 * std::f64::consts::TAU;
                        [x + radius * angle.cos(), y + radius * angle.sin()]
                    })
                    .collect();
                ring.push(ring[0]);
                ring
            }
        };
        let num = (rng.next_u64() >> 20) as i64;
        Row {
            coords,
            num,
            value: rng.next_f64() * 1000.0,
            name: format!("{}-{}", NAMES[i % NAMES.len()], num % 100_000),
        }
    })
}

/// A row's geometry as a `geo_types` value.
pub fn geo_geometry(kind: Kind, coords: &[[f64; 2]]) -> geo_types::Geometry {
    match kind {
        Kind::Points => geo_types::Point::new(coords[0][0], coords[0][1]).into(),
        Kind::Polygons => {
            geo_types::Polygon::new(coords.iter().map(|c| (c[0], c[1])).collect(), vec![]).into()
        }
    }
}

/// Append the little-endian ISO WKB of a row's geometry to `out`.
pub fn write_wkb(kind: Kind, coords: &[[f64; 2]], out: &mut Vec<u8>) {
    out.push(1);
    match kind {
        Kind::Points => out.extend_from_slice(&1u32.to_le_bytes()),
        Kind::Polygons => {
            out.extend_from_slice(&3u32.to_le_bytes());
            out.extend_from_slice(&1u32.to_le_bytes());
            out.extend_from_slice(&(coords.len() as u32).to_le_bytes());
        }
    }
    for [x, y] in coords {
        out.extend_from_slice(&x.to_le_bytes());
        out.extend_from_slice(&y.to_le_bytes());
    }
}

/// Arrow schema of a dataset: the property columns, then a `geoarrow.wkb` geometry column.
pub fn arrow_schema() -> SchemaRef {
    let geometry =
        Field::new(GEOMETRY_COLUMN, DataType::Binary, true).with_metadata(HashMap::from([
            (
                "ARROW:extension:name".to_string(),
                "geoarrow.wkb".to_string(),
            ),
            (
                "ARROW:extension:metadata".to_string(),
                format!(r#"{{"crs":"EPSG:{SRS_ID}","crs_type":"authority_code"}}"#),
            ),
        ]));
    Arc::new(Schema::new(vec![
        Field::new(COLUMNS[0], DataType::Int64, true),
        Field::new(COLUMNS[1], DataType::Float64, true),
        Field::new(COLUMNS[2], DataType::Utf8, true),
        geometry,
    ]))
}

/// A dataset as Arrow record batches of [`ARROW_BATCH_ROWS`] rows.
pub fn record_batches(kind: Kind, n: usize) -> Vec<RecordBatch> {
    let schema = arrow_schema();
    let mut batches = Vec::new();
    let mut rows = rows(kind, n).peekable();
    while rows.peek().is_some() {
        let chunk: Vec<Row> = rows.by_ref().take(ARROW_BATCH_ROWS).collect();
        let mut geometries = BinaryBuilder::new();
        let mut wkb = Vec::new();
        for row in &chunk {
            wkb.clear();
            write_wkb(kind, &row.coords, &mut wkb);
            geometries.append_value(&wkb);
        }
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from_iter_values(chunk.iter().map(|r| r.num))),
            Arc::new(Float64Array::from_iter_values(
                chunk.iter().map(|r| r.value),
            )),
            Arc::new(StringArray::from_iter_values(
                chunk.iter().map(|r| r.name.as_str()),
            )),
            Arc::new(geometries.finish()),
        ];
        batches.push(RecordBatch::try_new(schema.clone(), columns).expect("valid batch"));
    }
    batches
}

/// What a reader saw. Every runner must report the same values for the same
/// file, which proves that it decoded every geometry and every property.
#[derive(Clone, Copy, Debug, Default)]
pub struct Checksum {
    pub rows: u64,
    /// Sum of x + y over all vertices. Arrow readers leave it at 0: they hand
    /// over WKB and do not decode coordinates.
    pub coord_sum: f64,
    /// Total size of the geometries as WKB. Only Arrow readers fill it.
    pub wkb_bytes: u64,
    pub num_sum: i64,
    pub value_sum: f64,
    pub name_bytes: u64,
}

impl Checksum {
    /// Add the property columns of an Arrow batch. `num` may be Int32 or Int64.
    pub fn add_arrow_batch(&mut self, batch: &RecordBatch) {
        use arrow_array::Array;
        use arrow_array::cast::AsArray;
        use arrow_array::types::{Float64Type, Int32Type, Int64Type};

        self.rows += batch.num_rows() as u64;

        let num = batch.column_by_name(COLUMNS[0]).expect("num column");
        self.num_sum += match num.data_type() {
            DataType::Int64 => num.as_primitive::<Int64Type>().values().iter().sum::<i64>(),
            DataType::Int32 => num
                .as_primitive::<Int32Type>()
                .values()
                .iter()
                .map(|v| *v as i64)
                .sum::<i64>(),
            other => panic!("unexpected type of num: {other}"),
        };

        let value = batch.column_by_name(COLUMNS[1]).expect("value column");
        self.value_sum += value
            .as_primitive::<Float64Type>()
            .values()
            .iter()
            .sum::<f64>();

        let name = batch.column_by_name(COLUMNS[2]).expect("name column");
        self.name_bytes += match name.data_type() {
            DataType::Utf8 => name.as_string::<i32>().value_data().len(),
            DataType::LargeUtf8 => name.as_string::<i64>().value_data().len(),
            other => panic!("unexpected type of name: {other}"),
        } as u64;

        let geometry = batch.column_by_name(GEOMETRY_COLUMN).expect("geom column");
        assert_eq!(geometry.null_count(), 0);
        self.wkb_bytes += match geometry.data_type() {
            DataType::Binary => geometry.as_binary::<i32>().value_data().len(),
            DataType::LargeBinary => geometry.as_binary::<i64>().value_data().len(),
            other => panic!("unexpected type of geom: {other}"),
        } as u64;
    }
}

/// x + y over all vertices of a point or a polygon.
pub fn coord_sum(geometry: &impl geo_traits::GeometryTrait<T = f64>) -> f64 {
    use geo_traits::{CoordTrait, LineStringTrait, PointTrait, PolygonTrait};

    match geometry.as_type() {
        geo_traits::GeometryType::Point(point) => {
            let coord = point.coord().expect("non-empty point");
            coord.x() + coord.y()
        }
        geo_traits::GeometryType::Polygon(polygon) => {
            let mut sum = 0.0;
            for ring in polygon.exterior().into_iter().chain(polygon.interiors()) {
                for coord in ring.coords() {
                    sum += coord.x() + coord.y();
                }
            }
            sum
        }
        _ => panic!("unexpected geometry type"),
    }
}

/// A [`Checksum`] for a write: only the number of rows.
pub fn written(n: usize) -> Checksum {
    Checksum {
        rows: n as u64,
        ..Default::default()
    }
}

/// Command line of a runner: `<case> <points|polygons> <rows> <path> <iterations>`.
pub struct Args {
    pub case: String,
    pub kind: Kind,
    pub n: usize,
    pub path: String,
    pub iterations: usize,
}

impl Args {
    pub fn parse() -> Args {
        let args: Vec<String> = std::env::args().collect();
        if args.len() != 6 {
            eprintln!(
                "usage: {} <case> <points|polygons> <rows> <path> <iterations>",
                args[0]
            );
            std::process::exit(2);
        }
        Args {
            case: args[1].clone(),
            kind: Kind::parse(&args[2]),
            n: args[3].parse().expect("rows must be a number"),
            path: args[4].clone(),
            iterations: args[5].parse().expect("iterations must be a number"),
        }
    }
}

/// Remove a GeoPackage and its SQLite sidecar files.
fn remove_gpkg(path: &str) {
    for suffix in ["", "-journal", "-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{path}{suffix}"));
    }
}

/// Peak resident set size of this process, in kB.
fn peak_rss_kb() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|status| {
            status
                .lines()
                .find_map(|line| line.strip_prefix("VmHWM:"))
                .and_then(|rest| rest.split_whitespace().next()?.parse().ok())
        })
        .unwrap_or(0)
}

/// Time a read case: `f` opens the file, reads it, and closes it.
pub fn measure_read(args: &Args, mut f: impl FnMut() -> Checksum) {
    measure(args, || (), |()| f());
}

/// Time a write case. Before each run, the file of the previous one is
/// removed and `make_input` builds the data to write; neither is timed.
///
/// `f` may take the input out of the `&mut` if its API consumes it. What it
/// leaves behind is dropped after the clock stops.
pub fn measure_write<S>(
    args: &Args,
    mut make_input: impl FnMut() -> S,
    f: impl FnMut(&mut S) -> Checksum,
) {
    measure(
        args,
        || {
            remove_gpkg(&args.path);
            make_input()
        },
        f,
    );
}

/// Run `f` `args.iterations` times and print one JSON line with the timings.
fn measure<S>(args: &Args, mut setup: impl FnMut() -> S, mut f: impl FnMut(&mut S) -> Checksum) {
    let mut seconds = Vec::with_capacity(args.iterations);
    let mut last = Checksum::default();
    for _ in 0..args.iterations {
        let mut input = setup();
        let start = Instant::now();
        last = f(&mut input);
        seconds.push(start.elapsed().as_secs_f64());
    }
    let seconds: Vec<String> = seconds.iter().map(|s| format!("{s:.6}")).collect();
    println!(
        r#"{{"case":"{}","dataset":"{}","rows":{},"seconds":[{}],"peak_rss_kb":{},"checksum":{{"rows":{},"coord_sum":{:.6},"wkb_bytes":{},"num_sum":{},"value_sum":{:.6},"name_bytes":{}}}}}"#,
        args.case,
        args.kind.as_str(),
        args.n,
        seconds.join(","),
        peak_rss_kb(),
        last.rows,
        last.coord_sum,
        last.wkb_bytes,
        last.num_sum,
        last.value_sum,
        last.name_bytes,
    );
}
