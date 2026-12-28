//! Benchmark runner for GDAL's GPKG driver, through the GDAL C API.
//!
//! This calls `gdal-sys` directly instead of the `gdal` crate, so that it
//! builds against any GDAL version and measures GDAL alone.

use std::ffi::{CStr, CString, c_char, c_int, c_void};
use std::ptr::{null, null_mut};

use arrow_array::ffi::{FFI_ArrowArray, FFI_ArrowSchema};
use arrow_array::ffi_stream::{FFI_ArrowArrayStream, RecordBatchStreamReader};
use arrow_array::{Array, RecordBatch, StructArray};
use bench_common::{
    Args, COLUMNS, Checksum, GEOMETRY_COLUMN, Kind, LAYER_NAME, SRS_ID, measure_read,
    measure_write, record_batches, rows, written,
};
use gdal_sys::{
    GDALDatasetH, OGRFieldType, OGRGeometryH, OGRLayerH, OGRwkbGeometryType, OSRAxisMappingStrategy,
};

fn main() {
    unsafe { gdal_sys::GDALAllRegister() };
    if std::env::args().nth(1).as_deref() == Some("version") {
        let version =
            unsafe { CStr::from_ptr(gdal_sys::GDALVersionInfo(c"RELEASE_NAME".as_ptr())) };
        println!("{}", version.to_string_lossy());
        return;
    }
    let args = Args::parse();
    // By default, GDAL turns `synchronous` off for a file it creates, so its
    // commits don't wait for the disk. The other implementations keep SQLite's
    // default, FULL.
    unsafe {
        gdal_sys::CPLSetConfigOption(c"OGR_SQLITE_SYNCHRONOUS".as_ptr(), c"FULL".as_ptr());
    }
    match args.case.as_str() {
        "read-features" => measure_read(&args, || read_features(&args.path, args.kind)),
        "read-arrow" => measure_read(&args, || read_arrow(&args.path)),
        "write-features" | "write-features-no-spatial-index" => {
            let spatial_index = args.case == "write-features";
            measure_write(
                &args,
                || native_rows(args.kind, args.n),
                |rows| write_features(&args.path, args.kind, rows, spatial_index, true),
            )
        }
        "write-features-commit-each" => measure_write(
            &args,
            || native_rows(args.kind, args.n),
            |rows| write_features(&args.path, args.kind, rows, true, false),
        ),
        "write-arrow" => measure_write(
            &args,
            || record_batches(args.kind, args.n),
            |batches| write_arrow(&args.path, args.kind, batches, true),
        ),
        "write-arrow-commit-each" => measure_write(
            &args,
            || record_batches(args.kind, args.n),
            |batches| write_arrow(&args.path, args.kind, batches, false),
        ),
        other => panic!("unknown case '{other}'"),
    }
}

// From gdal.h; `gdal-sys` does not export these macros.
const GDAL_OF_READONLY: u32 = 0x00;
const GDAL_OF_VECTOR: u32 = 0x04;

fn cstring(s: &str) -> CString {
    CString::new(s).expect("no NUL byte")
}

// ---------------------------------------------------------------------------
// Read
// ---------------------------------------------------------------------------

fn open_layer(path: &str) -> (GDALDatasetH, OGRLayerH) {
    let path = cstring(path);
    let layer_name = cstring(LAYER_NAME);
    unsafe {
        let dataset = gdal_sys::GDALOpenEx(
            path.as_ptr(),
            GDAL_OF_VECTOR | GDAL_OF_READONLY,
            null(),
            null(),
            null(),
        );
        assert!(!dataset.is_null(), "GDALOpenEx failed");
        let layer = gdal_sys::GDALDatasetGetLayerByName(dataset, layer_name.as_ptr());
        assert!(!layer.is_null(), "layer not found");
        (dataset, layer)
    }
}

fn read_features(path: &str, kind: Kind) -> Checksum {
    let (dataset, layer) = open_layer(path);
    let mut checksum = Checksum::default();
    // Reused buffer for the vertices of a ring.
    let mut points: Vec<[f64; 2]> = Vec::new();
    unsafe {
        let defn = gdal_sys::OGR_L_GetLayerDefn(layer);
        let field_index = |name: &str| {
            let index = gdal_sys::OGR_FD_GetFieldIndex(defn, cstring(name).as_ptr());
            assert!(index >= 0, "field {name} not found");
            index
        };
        let [num, value, name] = COLUMNS.map(field_index);

        gdal_sys::OGR_L_ResetReading(layer);
        loop {
            let feature = gdal_sys::OGR_L_GetNextFeature(layer);
            if feature.is_null() {
                break;
            }
            checksum.rows += 1;

            let geometry = gdal_sys::OGR_F_GetGeometryRef(feature);
            assert!(!geometry.is_null());
            match kind {
                Kind::Points => {
                    checksum.coord_sum +=
                        gdal_sys::OGR_G_GetX(geometry, 0) + gdal_sys::OGR_G_GetY(geometry, 0);
                }
                Kind::Polygons => {
                    for i in 0..gdal_sys::OGR_G_GetGeometryCount(geometry) {
                        let ring = gdal_sys::OGR_G_GetGeometryRef(geometry, i);
                        let n = gdal_sys::OGR_G_GetPointCount(ring) as usize;
                        points.resize(n, [0.0; 2]);
                        let stride = size_of::<[f64; 2]>() as c_int;
                        let x = points.as_mut_ptr() as *mut f64;
                        gdal_sys::OGR_G_GetPoints(
                            ring,
                            x as *mut c_void,
                            stride,
                            x.add(1) as *mut c_void,
                            stride,
                            null_mut(),
                            0,
                        );
                        checksum.coord_sum += points.iter().map(|[x, y]| x + y).sum::<f64>();
                    }
                }
            }

            checksum.num_sum += gdal_sys::OGR_F_GetFieldAsInteger64(feature, num);
            checksum.value_sum += gdal_sys::OGR_F_GetFieldAsDouble(feature, value);
            let text = CStr::from_ptr(gdal_sys::OGR_F_GetFieldAsString(feature, name));
            checksum.name_bytes += text.to_bytes().len() as u64;

            gdal_sys::OGR_F_Destroy(feature);
        }
        gdal_sys::GDALClose(dataset);
    }
    checksum
}

fn read_arrow(path: &str) -> Checksum {
    let (dataset, layer) = open_layer(path);
    let mut checksum = Checksum::default();
    unsafe {
        let mut stream = FFI_ArrowArrayStream::empty();
        // `FFI_ArrowArrayStream` and GDAL's `ArrowArrayStream` are the same
        // struct of the Arrow C stream interface.
        let ok = gdal_sys::OGR_L_GetArrowStream(
            layer,
            &mut stream as *mut FFI_ArrowArrayStream as *mut gdal_sys::ArrowArrayStream,
            null_mut(),
        );
        assert!(ok, "OGR_L_GetArrowStream failed");
        let reader = RecordBatchStreamReader::try_new(stream).expect("stream reader");
        for batch in reader {
            checksum.add_arrow_batch(&batch.expect("batch"));
        }
        // The stream must be released before the dataset is closed; the
        // reader, dropped at the end of the loop, did that.
        gdal_sys::GDALClose(dataset);
    }
    checksum
}

// ---------------------------------------------------------------------------
// Write
// ---------------------------------------------------------------------------

/// A row as the values the OGR feature API takes.
struct NativeRow {
    geometry: OGRGeometryH,
    num: i64,
    value: f64,
    name: CString,
}

fn native_rows(kind: Kind, n: usize) -> Vec<NativeRow> {
    rows(kind, n)
        .map(|row| unsafe {
            let geometry = match kind {
                Kind::Points => {
                    let point = gdal_sys::OGR_G_CreateGeometry(OGRwkbGeometryType::wkbPoint);
                    gdal_sys::OGR_G_SetPoint_2D(point, 0, row.coords[0][0], row.coords[0][1]);
                    point
                }
                Kind::Polygons => {
                    let ring = gdal_sys::OGR_G_CreateGeometry(OGRwkbGeometryType::wkbLinearRing);
                    let stride = size_of::<[f64; 2]>() as c_int;
                    let x = row.coords.as_ptr() as *const f64;
                    gdal_sys::OGR_G_SetPoints(
                        ring,
                        row.coords.len() as c_int,
                        x as *const c_void,
                        stride,
                        x.add(1) as *const c_void,
                        stride,
                        null(),
                        0,
                    );
                    let polygon = gdal_sys::OGR_G_CreateGeometry(OGRwkbGeometryType::wkbPolygon);
                    gdal_sys::OGR_G_AddGeometryDirectly(polygon, ring);
                    polygon
                }
            };
            NativeRow {
                geometry,
                num: row.num,
                value: row.value,
                name: cstring(&row.name),
            }
        })
        .collect()
}

/// Create a GeoPackage with the benchmark layer, without property columns.
fn create_layer(path: &str, kind: Kind, spatial_index: bool) -> (GDALDatasetH, OGRLayerH) {
    let path = cstring(path);
    let layer_name = cstring(LAYER_NAME);
    let geometry_name = cstring(&format!("GEOMETRY_NAME={GEOMETRY_COLUMN}"));
    let spatial_index = cstring(if spatial_index {
        "SPATIAL_INDEX=YES"
    } else {
        "SPATIAL_INDEX=NO"
    });
    let mut options: [*mut c_char; 3] = [
        geometry_name.as_ptr() as *mut c_char,
        spatial_index.as_ptr() as *mut c_char,
        null_mut(),
    ];
    unsafe {
        let driver = gdal_sys::GDALGetDriverByName(c"GPKG".as_ptr());
        assert!(!driver.is_null(), "no GPKG driver");
        let dataset = gdal_sys::GDALCreate(
            driver,
            path.as_ptr(),
            0,
            0,
            0,
            gdal_sys::GDALDataType::GDT_Unknown,
            null_mut(),
        );
        assert!(!dataset.is_null(), "GDALCreate failed");

        let srs = gdal_sys::OSRNewSpatialReference(null());
        gdal_sys::OSRImportFromEPSG(srs, SRS_ID as c_int);
        gdal_sys::OSRSetAxisMappingStrategy(
            srs,
            OSRAxisMappingStrategy::OAMS_TRADITIONAL_GIS_ORDER,
        );
        let geometry_type = match kind {
            Kind::Points => OGRwkbGeometryType::wkbPoint,
            Kind::Polygons => OGRwkbGeometryType::wkbPolygon,
        };
        let layer = gdal_sys::GDALDatasetCreateLayer(
            dataset,
            layer_name.as_ptr(),
            srs,
            geometry_type,
            options.as_mut_ptr(),
        );
        assert!(!layer.is_null(), "GDALDatasetCreateLayer failed");
        gdal_sys::OSRRelease(srs);
        (dataset, layer)
    }
}

/// Without `transaction`, GDAL commits every feature.
fn write_features(
    path: &str,
    kind: Kind,
    rows: &mut Vec<NativeRow>,
    spatial_index: bool,
    transaction: bool,
) -> Checksum {
    let n = rows.len();
    let (dataset, layer) = create_layer(path, kind, spatial_index);
    unsafe {
        for (name, field_type) in [
            (COLUMNS[0], OGRFieldType::OFTInteger64),
            (COLUMNS[1], OGRFieldType::OFTReal),
            (COLUMNS[2], OGRFieldType::OFTString),
        ] {
            let field = gdal_sys::OGR_Fld_Create(cstring(name).as_ptr(), field_type);
            assert_eq!(gdal_sys::OGR_L_CreateField(layer, field, 1), 0);
            gdal_sys::OGR_Fld_Destroy(field);
        }

        if transaction {
            assert_eq!(gdal_sys::GDALDatasetStartTransaction(dataset, 0), 0);
        }
        let defn = gdal_sys::OGR_L_GetLayerDefn(layer);
        // The features take the geometries over.
        for row in rows.drain(..) {
            let feature = gdal_sys::OGR_F_Create(defn);
            gdal_sys::OGR_F_SetGeometryDirectly(feature, row.geometry);
            gdal_sys::OGR_F_SetFieldInteger64(feature, 0, row.num);
            gdal_sys::OGR_F_SetFieldDouble(feature, 1, row.value);
            gdal_sys::OGR_F_SetFieldString(feature, 2, row.name.as_ptr());
            assert_eq!(gdal_sys::OGR_L_CreateFeature(layer, feature), 0);
            gdal_sys::OGR_F_Destroy(feature);
        }
        if transaction {
            assert_eq!(gdal_sys::GDALDatasetCommitTransaction(dataset), 0);
        }
        // Closing the dataset builds the spatial index.
        gdal_sys::GDALClose(dataset);
    }
    written(n)
}

/// Without `transaction`, GDAL commits every batch.
fn write_arrow(path: &str, kind: Kind, batches: &[RecordBatch], transaction: bool) -> Checksum {
    let (dataset, layer) = create_layer(path, kind, true);
    let mut n = 0;
    unsafe {
        let schema = bench_common::arrow_schema();
        for field in schema.fields() {
            if field.name() == GEOMETRY_COLUMN {
                continue;
            }
            let ffi_field = FFI_ArrowSchema::try_from(field.as_ref()).expect("export field");
            let ok = gdal_sys::OGR_L_CreateFieldFromArrowSchema(
                layer,
                &ffi_field as *const FFI_ArrowSchema as *const gdal_sys::ArrowSchema,
                null_mut(),
            );
            assert!(ok, "OGR_L_CreateFieldFromArrowSchema failed");
        }

        if transaction {
            assert_eq!(gdal_sys::GDALDatasetStartTransaction(dataset, 0), 0);
        }
        for batch in batches {
            let array = StructArray::from(batch.clone());
            let (mut ffi_array, ffi_schema) =
                arrow_array::ffi::to_ffi(&array.to_data()).expect("export batch");
            let ok = gdal_sys::OGR_L_WriteArrowBatch(
                layer,
                &ffi_schema as *const FFI_ArrowSchema as *const gdal_sys::ArrowSchema,
                &mut ffi_array as *mut FFI_ArrowArray as *mut gdal_sys::ArrowArray,
                null_mut(),
            );
            assert!(ok, "OGR_L_WriteArrowBatch failed");
            n += batch.num_rows();
        }
        if transaction {
            assert_eq!(gdal_sys::GDALDatasetCommitTransaction(dataset), 0);
        }
        gdal_sys::GDALClose(dataset);
    }
    written(n)
}
