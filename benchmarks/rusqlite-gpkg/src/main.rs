//! Benchmark runner for `rusqlite-gpkg`, plus plain `rusqlite` as a floor.

use bench_common::{
    ARROW_BATCH_ROWS, Args, COLUMNS, Checksum, GEOMETRY_COLUMN, Kind, LAYER_NAME, SRS_ID,
    coord_sum, measure, record_batches, remove_gpkg, rows, write_wkb, written,
};
use rusqlite_gpkg::{
    ArrowGpkgReader, ArrowGpkgWriter, ColumnSpec, ColumnType, DimensionSpec, GeometryType, Gpkg,
    GpkgFeature, GpkgLayer, Value,
};

fn main() {
    let args = Args::parse();
    match args.case.as_str() {
        "read-features" => measure(&args, || (), |()| read_features(&args.path)),
        "read-features-batch-1000" => {
            measure(&args, || (), |()| read_features_batch(&args.path, 1000))
        }
        "read-features-batch-65536" => {
            measure(&args, || (), |()| read_features_batch(&args.path, 65_536))
        }
        "read-arrow" => measure(&args, || (), |()| read_arrow(&args.path)),
        "read-raw-rusqlite" => measure(&args, || (), |()| read_raw_rusqlite(&args.path)),
        "write-insert" => measure(
            &args,
            || {
                remove_gpkg(&args.path);
                native_rows(args.kind, args.n)
            },
            |rows| write_insert(&args.path, args.kind, &rows),
        ),
        "write-arrow" => measure(
            &args,
            || {
                remove_gpkg(&args.path);
                record_batches(args.kind, args.n)
            },
            |batches| write_arrow(&args.path, &batches),
        ),
        "write-raw-rusqlite" => measure(
            &args,
            || {
                remove_gpkg(&args.path);
                rows(args.kind, args.n).collect::<Vec<_>>()
            },
            |rows| write_raw_rusqlite(&args.path, args.kind, &rows, true),
        ),
        "write-raw-rusqlite-no-spatial-index" => measure(
            &args,
            || {
                remove_gpkg(&args.path);
                rows(args.kind, args.n).collect::<Vec<_>>()
            },
            |rows| write_raw_rusqlite(&args.path, args.kind, &rows, false),
        ),
        other => panic!("unknown case '{other}'"),
    }
}

// ---------------------------------------------------------------------------
// Read
// ---------------------------------------------------------------------------

fn add_feature(checksum: &mut Checksum, feature: &GpkgFeature) {
    checksum.rows += 1;
    checksum.coord_sum += coord_sum(&feature.geometry().expect("geometry"));
    // The properties are in the order of the columns: num, value, name.
    match feature.properties() {
        [Value::Integer(num), Value::Real(value), Value::Text(name)] => {
            checksum.num_sum += num;
            checksum.value_sum += value;
            checksum.name_bytes += name.len() as u64;
        }
        other => panic!("unexpected properties: {other:?}"),
    }
}

fn read_features(path: &str) -> Checksum {
    let gpkg = Gpkg::open_read_only(path).expect("open");
    let layer = gpkg.get_layer(LAYER_NAME).expect("layer");
    let mut checksum = Checksum::default();
    for feature in layer.features().expect("features") {
        add_feature(&mut checksum, &feature);
    }
    checksum
}

fn read_features_batch(path: &str, batch_size: u32) -> Checksum {
    let gpkg = Gpkg::open_read_only(path).expect("open");
    let layer = gpkg.get_layer(LAYER_NAME).expect("layer");
    let mut checksum = Checksum::default();
    for batch in layer.features_batch(batch_size).expect("features_batch") {
        for feature in batch.expect("batch") {
            add_feature(&mut checksum, &feature);
        }
    }
    checksum
}

fn read_arrow(path: &str) -> Checksum {
    let gpkg = Gpkg::open_read_only(path).expect("open");
    let reader = ArrowGpkgReader::new(&gpkg, LAYER_NAME, ARROW_BATCH_ROWS as u32).expect("reader");
    let mut checksum = Checksum::default();
    for batch in reader {
        checksum.add_arrow_batch(&batch.expect("batch"));
    }
    checksum
}

/// Size of the GeoPackage binary header in front of the WKB.
fn gpkg_header_len(blob: &[u8]) -> usize {
    assert_eq!(&blob[..2], b"GP");
    let envelope_len = match (blob[3] >> 1) & 0b111 {
        0 => 0,
        1 => 32,
        2 | 3 => 48,
        4 => 64,
        other => panic!("invalid envelope indicator {other}"),
    };
    8 + envelope_len
}

/// The floor: step through the rows with plain `rusqlite` and borrow every
/// value from SQLite, with no allocation per row.
fn read_raw_rusqlite(path: &str) -> Checksum {
    let conn =
        rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .expect("open");
    let sql = format!(
        r#"SELECT "{GEOMETRY_COLUMN}", "{}", "{}", "{}" FROM "{LAYER_NAME}""#,
        COLUMNS[0], COLUMNS[1], COLUMNS[2]
    );
    let mut stmt = conn.prepare(&sql).expect("prepare");
    let mut rows = stmt.query([]).expect("query");
    let mut checksum = Checksum::default();
    while let Some(row) = rows.next().expect("row") {
        let blob = row.get_ref(0).expect("geom").as_blob().expect("blob");
        let wkb = wkb::reader::Wkb::try_new(&blob[gpkg_header_len(blob)..]).expect("wkb");
        checksum.rows += 1;
        checksum.coord_sum += coord_sum(&wkb);
        checksum.num_sum += row.get_ref(1).expect("num").as_i64().expect("integer");
        checksum.value_sum += row.get_ref(2).expect("value").as_f64().expect("real");
        checksum.name_bytes += row.get_ref(3).expect("name").as_str().expect("text").len() as u64;
    }
    checksum
}

// ---------------------------------------------------------------------------
// Write
// ---------------------------------------------------------------------------

fn create_layer(gpkg: &Gpkg, kind: Kind) -> GpkgLayer {
    let columns = [
        (COLUMNS[0], ColumnType::Integer),
        (COLUMNS[1], ColumnType::Double),
        (COLUMNS[2], ColumnType::Varchar),
    ]
    .map(|(name, column_type)| ColumnSpec {
        name: name.to_string(),
        column_type,
    });
    let geometry_type = match kind {
        Kind::Points => GeometryType::Point,
        Kind::Polygons => GeometryType::Polygon,
    };
    gpkg.create_layer(
        LAYER_NAME,
        GEOMETRY_COLUMN,
        geometry_type,
        DimensionSpec::xy(),
        SRS_ID,
        &columns,
    )
    .expect("create_layer")
}

/// The dataset as the values `GpkgLayer::insert()` takes.
fn native_rows(kind: Kind, n: usize) -> Vec<(geo_types::Geometry, [Value; 3])> {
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
            let properties = [
                Value::Integer(row.num),
                Value::Real(row.value),
                Value::Text(row.name),
            ];
            (geometry, properties)
        })
        .collect()
}

fn write_insert(path: &str, kind: Kind, rows: &[(geo_types::Geometry, [Value; 3])]) -> Checksum {
    let gpkg = Gpkg::open(path).expect("open");
    let layer = create_layer(&gpkg, kind);
    for (geometry, properties) in rows {
        layer.insert(geometry, properties.iter()).expect("insert");
    }
    written(rows.len())
}

fn write_arrow(path: &str, batches: &[arrow_array::RecordBatch]) -> Checksum {
    let gpkg = Gpkg::open(path).expect("open");
    let mut writer = ArrowGpkgWriter::new(&gpkg, LAYER_NAME).expect("writer");
    let mut n = 0;
    for batch in batches {
        writer.write(batch).expect("write");
        n += batch.num_rows();
    }
    written(n)
}

/// What a transaction would buy: the layer `rusqlite-gpkg` creates, filled
/// with plain `rusqlite` in a single transaction.
///
/// With `spatial_index`, the R-tree triggers `rusqlite-gpkg` installs update
/// the index row by row. Without, the triggers are dropped first, which leaves
/// a file without a usable spatial index: the floor of what SQLite can do.
fn write_raw_rusqlite(
    path: &str,
    kind: Kind,
    rows: &[bench_common::Row],
    spatial_index: bool,
) -> Checksum {
    {
        let gpkg = Gpkg::open(path).expect("open");
        create_layer(&gpkg, kind);
    }
    let conn = rusqlite::Connection::open(path).expect("open");
    // The R-tree triggers call ST_MinX() and friends.
    rusqlite_gpkg::register_spatial_functions(&conn).expect("register functions");
    if !spatial_index {
        let triggers: Vec<String> = conn
            .prepare("SELECT name FROM sqlite_master WHERE type = 'trigger' AND tbl_name = ?1")
            .expect("prepare")
            .query_map([LAYER_NAME], |row| row.get(0))
            .expect("query")
            .collect::<rusqlite::Result<_>>()
            .expect("triggers");
        assert!(!triggers.is_empty());
        for trigger in triggers {
            conn.execute_batch(&format!(r#"DROP TRIGGER "{trigger}""#))
                .expect("drop trigger");
        }
    }
    conn.execute_batch("BEGIN").expect("begin");
    {
        let sql = format!(
            r#"INSERT INTO "{LAYER_NAME}" ("{GEOMETRY_COLUMN}", "{}", "{}", "{}") VALUES (?1, ?2, ?3, ?4)"#,
            COLUMNS[0], COLUMNS[1], COLUMNS[2]
        );
        let mut stmt = conn.prepare(&sql).expect("prepare");
        let mut blob = Vec::new();
        for row in rows {
            // GeoPackage binary header: magic, version, flags (little endian,
            // no envelope), srs_id.
            blob.clear();
            blob.extend_from_slice(&[b'G', b'P', 0, 0b0000_0001]);
            blob.extend_from_slice(&(SRS_ID as i32).to_le_bytes());
            write_wkb(kind, &row.coords, &mut blob);
            stmt.execute(rusqlite::params![blob, row.num, row.value, row.name])
                .expect("insert");
        }
    }
    conn.execute_batch("COMMIT").expect("commit");
    written(rows.len())
}
