//! Benchmark runner for `rusqlite-gpkg`, plus plain `rusqlite` as a floor.

use bench_common::{
    ARROW_BATCH_ROWS, Args, COLUMNS, Checksum, GEOMETRY_COLUMN, Kind, LAYER_NAME, SRS_ID,
    coord_sum, geo_geometry, measure_read, measure_write, record_batches, rows, write_wkb, written,
};
use rusqlite_gpkg::{
    ArrowGpkgReader, ArrowGpkgWriter, ColumnSpec, ColumnType, DimensionSpec, GeometryType, Gpkg,
    GpkgFeature, GpkgLayer, Value, ValueRef,
};

fn main() {
    let args = Args::parse();
    match args.case.as_str() {
        "read-features" => measure_read(&args, || read_features(&args.path)),
        "read-features-batch-1000" => measure_read(&args, || read_features_batch(&args.path, 1000)),
        "read-features-batch-65536" => {
            measure_read(&args, || read_features_batch(&args.path, 65_536))
        }
        "read-for-each-feature" => measure_read(&args, || read_for_each_feature(&args.path)),
        "read-arrow" => measure_read(&args, || read_arrow(&args.path)),
        "read-raw-rusqlite" => measure_read(&args, || read_raw_rusqlite(&args.path)),
        "write-insert" => measure_write(
            &args,
            || native_rows(args.kind, args.n),
            |rows| write_insert(&args.path, args.kind, rows),
        ),
        "write-insert-bulk" => measure_write(
            &args,
            || native_rows(args.kind, args.n),
            |rows| write_insert_bulk(&args.path, args.kind, rows),
        ),
        "write-arrow" => measure_write(
            &args,
            || record_batches(args.kind, args.n),
            |batches| write_arrow(&args.path, batches),
        ),
        "write-arrow-bulk" => measure_write(
            &args,
            || record_batches(args.kind, args.n),
            |batches| write_arrow_bulk(&args.path, batches),
        ),
        "write-raw-rusqlite" | "write-raw-rusqlite-no-spatial-index" => {
            let spatial_index = args.case == "write-raw-rusqlite";
            measure_write(
                &args,
                || rows(args.kind, args.n).collect::<Vec<_>>(),
                |rows| write_raw_rusqlite(&args.path, args.kind, rows, spatial_index),
            )
        }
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

/// `GpkgLayer::for_each_feature()`, which lends one row at a time.
fn read_for_each_feature(path: &str) -> Checksum {
    let gpkg = Gpkg::open_read_only(path).expect("open");
    let layer = gpkg.get_layer(LAYER_NAME).expect("layer");
    let mut checksum = Checksum::default();
    layer
        .for_each_feature(|feature| {
            checksum.rows += 1;
            checksum.coord_sum += coord_sum(&feature.geometry()?);
            // The properties are in the order of the columns: num, value, name.
            match [
                feature.property_at(0)?,
                feature.property_at(1)?,
                feature.property_at(2)?,
            ] {
                [
                    ValueRef::Integer(num),
                    ValueRef::Real(value),
                    ValueRef::Text(name),
                ] => {
                    checksum.num_sum += num;
                    checksum.value_sum += value;
                    checksum.name_bytes += name.len() as u64;
                }
                other => panic!("unexpected properties: {other:?}"),
            }
            Ok(())
        })
        .expect("for_each_feature");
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
    // The same flags as `Gpkg::open_read_only()`.
    let flags =
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let conn = rusqlite::Connection::open_with_flags(path, flags).expect("open");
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
            (
                geo_geometry(kind, &row.coords),
                [
                    Value::Integer(row.num),
                    Value::Real(row.value),
                    Value::Text(row.name),
                ],
            )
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

fn write_insert_bulk(
    path: &str,
    kind: Kind,
    rows: &[(geo_types::Geometry, [Value; 3])],
) -> Checksum {
    let gpkg = Gpkg::open(path).expect("open");
    let layer = create_layer(&gpkg, kind);
    layer
        .bulk_write(|| {
            for (geometry, properties) in rows {
                layer.insert(geometry, properties.iter())?;
            }
            Ok(())
        })
        .expect("bulk_write");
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

/// Write the batches in `GpkgLayer::bulk_write()`. The layer must exist for
/// that, and it is the writer that creates it, so an empty batch goes first.
/// (With the first real batch instead, its rows would go through the triggers.)
fn write_arrow_bulk(path: &str, batches: &[arrow_array::RecordBatch]) -> Checksum {
    let gpkg = Gpkg::open(path).expect("open");
    let mut writer = ArrowGpkgWriter::new(&gpkg, LAYER_NAME).expect("writer");
    writer.write(&batches[0].slice(0, 0)).expect("create layer");
    let layer = gpkg.get_layer(LAYER_NAME).expect("layer");
    let mut n = 0;
    layer
        .bulk_write(|| {
            for batch in batches {
                writer.write(batch)?;
                n += batch.num_rows();
            }
            Ok(())
        })
        .expect("bulk_write");
    written(n)
}

/// What the spatial index costs: the layer `rusqlite-gpkg` creates, filled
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
    let tx = conn.unchecked_transaction().expect("begin");
    {
        let sql = format!(
            r#"INSERT INTO "{LAYER_NAME}" ("{GEOMETRY_COLUMN}", "{}", "{}", "{}") VALUES (?1, ?2, ?3, ?4)"#,
            COLUMNS[0], COLUMNS[1], COLUMNS[2]
        );
        let mut stmt = tx.prepare(&sql).expect("prepare");
        let mut blob = Vec::new();
        for row in rows {
            // GeoPackage binary header: magic, version, flags (little endian,
            // no envelope), srs_id.
            blob.clear();
            blob.extend_from_slice(&[b'G', b'P', 0, 0b0000_0001]);
            blob.extend_from_slice(&SRS_ID.to_le_bytes());
            write_wkb(kind, &row.coords, &mut blob);
            stmt.execute(rusqlite::params![blob, row.num, row.value, row.name])
                .expect("insert");
        }
    }
    tx.commit().expect("commit");
    written(rows.len())
}
