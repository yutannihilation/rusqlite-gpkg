//! Arrow integration for reading and writing GeoPackage data as `RecordBatch`es.
//!
//! This module is available behind the `arrow` feature and exposes:
//!
//! - [`ArrowGpkgReader`] / [`ArrowGpkgWriter`] for feature layers (with geometry).
//! - [`ArrowGpkgAttributeReader`][attribute_reader::ArrowGpkgAttributeReader] / [`ArrowGpkgAttributeWriter`][attribute_writer::ArrowGpkgAttributeWriter] for attribute tables (no geometry).
//!
//! ## Example
//!
//! ```no_run
//! use rusqlite_gpkg::{ArrowGpkgReader, Gpkg};
//!
//! let gpkg = Gpkg::open_read_only("data/example.gpkg")?;
//! let mut reader = ArrowGpkgReader::new(&gpkg, "points", 1024)?;
//! while let Some(batch) = reader.next() {
//!     let batch = batch?;
//!     println!("rows = {}", batch.num_rows());
//! }
//! # Ok::<(), rusqlite_gpkg::GpkgError>(())
//! ```
//!
//! The reader borrows the `Gpkg` because it holds a prepared `rusqlite::Statement`,
//! so the `Gpkg` must outlive the reader.
//!
//! ## Primary key
//!
//! The first column of the record batches is the primary key of the table, usually `fid`. Its type
//! is that of any other column: `Int64` for an integer key, and, for example, `Utf8` for a text
//! one. The readers mark it with the field metadata `rusqlite_gpkg:primary_key` = `true`.
//!
//! The writers store an integer column with this mark as the primary key of the new table, so a
//! copy keeps the ids. Its name is always `fid`, whatever that of the column is. SQLite assigns an
//! id where the column is null, or to all rows if there is no such column.
//!
//! To let SQLite assign new ids, for example when the ids of two sources overlap, remove the column
//! with `RecordBatch::project()` or `RecordBatch::remove_column()`.
//!
//! ## Geometry handling
//!
//! Geometry columns are stored as WKB in the record batch. You can access the raw
//! bytes using `geoarrow_array`:
//!
//! ```no_run
//! use geoarrow_array::array::WkbArray;
//! use geoarrow_array::GeoArrowArrayAccessor;
//! use rusqlite_gpkg::{ArrowGpkgReader, Gpkg};
//!
//! fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     let gpkg = Gpkg::open_read_only("data/example.gpkg")?;
//!     let mut reader = ArrowGpkgReader::new(&gpkg, "points", 256)?;
//!     if let Some(batch) = reader.next() {
//!         let batch = batch?;
//!         let geom_index = batch.num_columns() - 1;
//!         let schema = batch.schema();
//!         let geom_field = schema.field(geom_index).as_ref();
//!         let geom_array =
//!             WkbArray::try_from((batch.column(geom_index).as_ref(), geom_field))?;
//!
//!         let wkb = geom_array.value(0)?;
//!         let _bytes: &[u8] = wkb.buf();
//!     }
//!     Ok(())
//! }
//! ```

pub mod attribute_reader;
pub mod attribute_writer;
pub mod reader;
pub mod writer;

use crate::conversions::column_type_from_str;
use crate::ogc_sql::{SQL_PRIMARY_KEY_TYPE, SQL_SELECT_GPKG_SPATIAL_REF_SYS};
use crate::types::{ColumnSpec, ColumnType};
use crate::{Gpkg, GpkgError, ValueRef};
use arrow_schema::FieldRef;
use geoarrow_array::builder::WkbBuilder;
use geoarrow_schema::{Crs, Metadata, WkbType};
use rusqlite::OptionalExtension;
use std::borrow::Cow;
use std::sync::Arc;

/// Look up the CRS of `srs_id`, which is only a key of `gpkg_spatial_ref_sys` and not
/// necessarily an EPSG code.
///
/// - An EPSG code (`organization` is `EPSG`) becomes PROJJSON, if `epsg-utils` knows the code.
/// - Otherwise, the stored WKT is used. GeoArrow has no CRS type for WKT1, so the type is unknown.
/// - Without a WKT, it is an authority code (e.g., `ESRI:54009`), or no CRS at all if there is
///   no organization, as in the undefined SRSs (0 and -1).
/// - If `srs_id` is not registered, it is passed as an opaque SRID.
fn crs_from_srs_id(gpkg: &Gpkg, srs_id: i32) -> crate::Result<Crs> {
    let row = gpkg
        .conn
        .query_row(SQL_SELECT_GPKG_SPATIAL_REF_SYS, [srs_id], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, String>(2)?,
            ))
        })
        .optional()?;
    let Some((organization, code, definition)) = row else {
        return Ok(Crs::from_srid(srs_id.to_string()));
    };

    if organization.eq_ignore_ascii_case("EPSG")
        && let Ok(epsg_code) = i32::try_from(code)
        && let Ok(projjson) = epsg_utils::epsg_to_projjson(epsg_code)
    {
        let value = serde_json::from_str(projjson).expect("PROJJSON from epsg-utils must be valid");
        return Ok(Crs::from_projjson(value));
    }

    if !definition.trim().is_empty() && !definition.eq_ignore_ascii_case("undefined") {
        return Ok(Crs::from_unknown_crs_type(definition));
    }

    if organization.eq_ignore_ascii_case("NONE") {
        return Ok(Crs::default());
    }
    Ok(Crs::from_authority_code(format!("{organization}:{code}")))
}

pub(crate) fn wkb_type_from_srs_id(gpkg: &Gpkg, srs_id: i32) -> crate::Result<WkbType> {
    let metadata = Metadata::new(crs_from_srs_id(gpkg, srs_id)?, None);
    Ok(WkbType::new(Arc::new(metadata)))
}

pub(crate) fn wkb_field(field_name: &str, wkb_type: &WkbType) -> arrow_schema::Field {
    geoarrow_schema::GeoArrowType::Wkb(wkb_type.clone()).to_field(field_name, true)
}

pub(crate) fn wkb_builder(wkb_type: &WkbType, batch_size: usize) -> WkbBuilder<i32> {
    WkbBuilder::with_capacity(
        wkb_type.clone(),
        geoarrow_array::capacity::WkbCapacity::new(21 * batch_size, batch_size),
    )
}

/// The key of the field metadata that marks the primary key. The value is `true`.
const PRIMARY_KEY_METADATA_KEY: &str = "rusqlite_gpkg:primary_key";

/// The columns of the record batches that a reader returns, except the geometry column of a layer:
/// the primary key and the property columns.
fn columns_with_primary_key(
    gpkg: &Gpkg,
    table_name: &str,
    primary_key_column: &str,
    property_columns: &[ColumnSpec],
) -> crate::Result<Vec<ColumnSpec>> {
    let declared_type: String = gpkg
        .conn
        .query_row(SQL_PRIMARY_KEY_TYPE, [table_name], |row| row.get(0))?;
    let primary_key = ColumnSpec {
        name: primary_key_column.to_string(),
        column_type: column_type_from_str(&declared_type),
    };
    Ok(std::iter::once(primary_key)
        .chain(property_columns.iter().cloned())
        .collect())
}

/// Mark a field as the primary key, so that the writers can tell it from the property columns.
fn mark_primary_key(field: &mut FieldRef) {
    let field = Arc::make_mut(field);
    let mut metadata = field.metadata().clone();
    metadata.insert(PRIMARY_KEY_METADATA_KEY.to_string(), "true".to_string());
    field.set_metadata(metadata);
}

/// Find the column to store as the primary key: the one that a reader marked, if it is an integer.
/// The primary key of a new table is always an integer, so another one is a property column.
fn primary_key_index(schema: &arrow_schema::Schema) -> Option<usize> {
    schema.fields().iter().position(|field| {
        field
            .metadata()
            .get(PRIMARY_KEY_METADATA_KEY)
            .is_some_and(|value| value == "true")
            && arrow_type_to_column_type(field.data_type()) == Some(ColumnType::Integer)
    })
}

/// The columns that a writer inserts into a new table, except the geometry column of a layer: the
/// primary key, if the batches have it, and the property columns.
fn columns_to_insert(
    primary_key_index: Option<usize>,
    primary_key_column: &str,
    property_columns: Vec<ColumnSpec>,
) -> Vec<ColumnSpec> {
    let primary_key = primary_key_index.map(|_| ColumnSpec {
        name: primary_key_column.to_string(),
        column_type: ColumnType::Integer,
    });
    primary_key.into_iter().chain(property_columns).collect()
}

/// The GeoPackage type to store an Arrow type as, or `None` if the Arrow type is not supported.
fn arrow_type_to_column_type(dt: &arrow_schema::DataType) -> Option<ColumnType> {
    use arrow_schema::DataType;
    match dt {
        DataType::Boolean => Some(ColumnType::Boolean),
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
            Some(ColumnType::Integer)
        }
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => {
            Some(ColumnType::Integer)
        }
        DataType::Float32 | DataType::Float64 => Some(ColumnType::Double),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Some(ColumnType::Varchar),
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => Some(ColumnType::Blob),
        _ => None,
    }
}

fn field_to_column_spec(field: &arrow_schema::Field) -> crate::Result<ColumnSpec> {
    let column_type = arrow_type_to_column_type(field.data_type()).ok_or_else(|| {
        GpkgError::UnsupportedArrowType {
            column: field.name().clone(),
            data_type: field.data_type().clone(),
        }
    })?;
    Ok(ColumnSpec {
        name: field.name().clone(),
        column_type,
    })
}

/// Check that a batch has the same columns as the first one that a writer got: the same names and
/// GeoPackage column types in the same order. Arrow types that are stored in the same way (e.g.,
/// `Utf8` and `LargeUtf8`) can be mixed. Nullability and metadata don't matter.
///
/// The type of the geometry column, if any, is not checked, because it depends on the encoding.
fn check_same_columns(
    expected: &arrow_schema::Schema,
    actual: &arrow_schema::Schema,
    geom_index: Option<usize>,
) -> crate::Result<()> {
    let mismatch = |reason| Err(crate::GpkgError::ArrowSchemaMismatch { reason });

    let (expected, actual) = (expected.fields(), actual.fields());
    if expected.len() != actual.len() {
        return mismatch(format!(
            "expected {} columns, got {}",
            expected.len(),
            actual.len()
        ));
    }
    for (i, (expected, actual)) in expected.iter().zip(actual).enumerate() {
        // An unsupported type has no column type, so it never matches a supported one.
        let same_type = geom_index == Some(i)
            || arrow_type_to_column_type(expected.data_type())
                == arrow_type_to_column_type(actual.data_type());
        if expected.name() != actual.name() || !same_type {
            return mismatch(format!(
                "expected column {i} to be '{}' ({}), got '{}' ({})",
                expected.name(),
                expected.data_type(),
                actual.name(),
                actual.data_type()
            ));
        }
    }
    Ok(())
}

/// Get the primary key of a row, to read the next batch from there.
///
/// It can be of any type, not only an integer. SQLite allows
/// NULL in a primary key other than `INTEGER PRIMARY KEY`, but nothing comes
/// after NULL in a comparison, so the remaining rows would be lost silently.
fn non_null_primary_key(
    row: &rusqlite::Row<'_>,
    index: usize,
) -> crate::Result<rusqlite::types::Value> {
    match row.get(index)? {
        rusqlite::types::Value::Null => Err(crate::GpkgError::InvalidArrowValue {
            expected: "non-NULL primary key",
            actual: "NULL",
        }),
        key => Ok(key),
    }
}

/// Convert a value of a `ColumnType::Other` column, which can be of any type, to
/// a string. NULL is `None`, and a BLOB is in hexadecimal, as `hex()` of SQLite
/// returns it.
fn value_to_string(value: ValueRef<'_>) -> Option<Cow<'_, str>> {
    match value {
        ValueRef::Null => None,
        ValueRef::Integer(i) => Some(i.to_string().into()),
        // `{:?}` keeps `.0`, and uses an exponent for very large and small numbers.
        ValueRef::Real(f) => Some(format!("{f:?}").into()),
        ValueRef::Text(t) => Some(t.into()),
        ValueRef::Blob(b) => {
            const DIGITS: &[u8; 16] = b"0123456789ABCDEF";
            let mut hex = String::with_capacity(2 * b.len());
            for byte in b {
                hex.push(DIGITS[usize::from(byte >> 4)] as char);
                hex.push(DIGITS[usize::from(byte & 0xF)] as char);
            }
            Some(hex.into())
        }
    }
}

/// The name of the SQLite type of a value, for error messages.
fn value_type_name(value: ValueRef<'_>) -> &'static str {
    match value {
        ValueRef::Null => "NULL",
        ValueRef::Integer(_) => "INTEGER",
        ValueRef::Real(_) => "REAL",
        ValueRef::Text(_) => "TEXT",
        ValueRef::Blob(_) => "BLOB",
    }
}

/// Extract a rusqlite-compatible value from an Arrow array at the given row index.
///
/// The array must be of a type that [`arrow_type_to_column_type`] supports.
fn extract_value(
    array: &dyn arrow_array::Array,
    row_idx: usize,
) -> crate::Result<rusqlite::types::Value> {
    if array.is_null(row_idx) {
        return Ok(rusqlite::types::Value::Null);
    }

    if let Some(a) = array.as_any().downcast_ref::<arrow_array::BooleanArray>() {
        return Ok(rusqlite::types::Value::Integer(if a.value(row_idx) {
            1
        } else {
            0
        }));
    }
    if let Some(a) = array.as_any().downcast_ref::<arrow_array::Int8Array>() {
        return Ok(rusqlite::types::Value::Integer(a.value(row_idx) as i64));
    }
    if let Some(a) = array.as_any().downcast_ref::<arrow_array::Int16Array>() {
        return Ok(rusqlite::types::Value::Integer(a.value(row_idx) as i64));
    }
    if let Some(a) = array.as_any().downcast_ref::<arrow_array::Int32Array>() {
        return Ok(rusqlite::types::Value::Integer(a.value(row_idx) as i64));
    }
    if let Some(a) = array.as_any().downcast_ref::<arrow_array::Int64Array>() {
        return Ok(rusqlite::types::Value::Integer(a.value(row_idx)));
    }
    if let Some(a) = array.as_any().downcast_ref::<arrow_array::UInt8Array>() {
        return Ok(rusqlite::types::Value::Integer(a.value(row_idx) as i64));
    }
    if let Some(a) = array.as_any().downcast_ref::<arrow_array::UInt16Array>() {
        return Ok(rusqlite::types::Value::Integer(a.value(row_idx) as i64));
    }
    if let Some(a) = array.as_any().downcast_ref::<arrow_array::UInt32Array>() {
        return Ok(rusqlite::types::Value::Integer(a.value(row_idx) as i64));
    }
    if let Some(a) = array.as_any().downcast_ref::<arrow_array::UInt64Array>() {
        return Ok(crate::Value::try_from(a.value(row_idx))?.into());
    }
    if let Some(a) = array.as_any().downcast_ref::<arrow_array::Float32Array>() {
        return Ok(rusqlite::types::Value::Real(a.value(row_idx) as f64));
    }
    if let Some(a) = array.as_any().downcast_ref::<arrow_array::Float64Array>() {
        return Ok(rusqlite::types::Value::Real(a.value(row_idx)));
    }
    if let Some(a) = array.as_any().downcast_ref::<arrow_array::StringArray>() {
        return Ok(rusqlite::types::Value::Text(a.value(row_idx).to_string()));
    }
    if let Some(a) = array
        .as_any()
        .downcast_ref::<arrow_array::LargeStringArray>()
    {
        return Ok(rusqlite::types::Value::Text(a.value(row_idx).to_string()));
    }
    if let Some(a) = array
        .as_any()
        .downcast_ref::<arrow_array::StringViewArray>()
    {
        return Ok(rusqlite::types::Value::Text(a.value(row_idx).to_string()));
    }
    if let Some(a) = array.as_any().downcast_ref::<arrow_array::BinaryArray>() {
        return Ok(rusqlite::types::Value::Blob(a.value(row_idx).to_vec()));
    }
    if let Some(a) = array
        .as_any()
        .downcast_ref::<arrow_array::LargeBinaryArray>()
    {
        return Ok(rusqlite::types::Value::Blob(a.value(row_idx).to_vec()));
    }
    if let Some(a) = array
        .as_any()
        .downcast_ref::<arrow_array::BinaryViewArray>()
    {
        return Ok(rusqlite::types::Value::Blob(a.value(row_idx).to_vec()));
    }

    // The writers reject the other types from the schema, before they read any value.
    unreachable!("unsupported Arrow data type: {}", array.data_type())
}

#[cfg(test)]
fn epsg_wkb_type(epsg_code: u32) -> WkbType {
    let crs = Crs::from_authority_code(format!("EPSG:{epsg_code}"));
    WkbType::new(Arc::new(Metadata::new(crs, None)))
}

/// Test helper to build a geometry field without a GeoPackage.
#[cfg(test)]
pub(crate) fn wkb_geometry_field(field_name: &str, epsg_code: u32) -> arrow_schema::Field {
    wkb_field(field_name, &epsg_wkb_type(epsg_code))
}

/// Test helper to build a geometry array without a GeoPackage.
#[cfg(test)]
pub(crate) fn wkb_geometry_builder(epsg_code: u32, capacity: usize) -> WkbBuilder<i32> {
    wkb_builder(&epsg_wkb_type(epsg_code), capacity)
}

#[cfg(test)]
mod tests {
    use super::{PRIMARY_KEY_METADATA_KEY, extract_value, mark_primary_key};
    use crate::params;
    use crate::types::DimensionSpec;
    use crate::{
        ArrowGpkgAttributeReader, ArrowGpkgAttributeWriter, ArrowGpkgReader, ArrowGpkgWriter, Gpkg,
        GpkgError, Result,
    };
    use arrow_array::cast::AsArray;
    use arrow_array::types::Int64Type;
    use arrow_array::{ArrayRef, Int64Array, RecordBatch, RecordBatchReader, UInt64Array};
    use arrow_schema::{DataType, Field, Schema};
    use geo_types::Point;
    use geoarrow_schema::{Crs, CrsType, Metadata};
    use std::sync::Arc;
    use wkb::reader::GeometryType;

    const LOCAL_WKT: &str = r#"LOCAL_CS["Site grid",UNIT["metre",1]]"#;

    /// Create a layer with the SRS, and return the CRS that the reader reports. The CRS in the
    /// schema of the reader and in that of the record batches must be the same.
    fn read_crs(gpkg: &Gpkg, srs_id: i32) -> Result<Crs> {
        let layer = gpkg.create_layer(
            "points",
            "geom",
            GeometryType::Point,
            DimensionSpec::xy(),
            srs_id,
            &[],
        )?;
        layer.insert(Point::new(1.0, 2.0), params![])?;

        let mut reader = ArrowGpkgReader::new(gpkg, "points", 10)?;
        let schema = reader.schema();
        let batch = reader.next().expect("one batch")?;
        assert_eq!(schema, batch.schema());

        Ok(Metadata::try_from(schema.field(1))?.crs().clone())
    }

    fn projjson_id(crs: &Crs) -> &serde_json::Value {
        assert_eq!(crs.crs_type(), Some(CrsType::Projjson));
        &crs.crs_value().expect("crs")["id"]
    }

    #[test]
    fn extract_value_rejects_uint64_above_i64_max() -> Result<()> {
        let max = i64::MAX as u64;
        let array = UInt64Array::from(vec![max, max + 1]);
        assert_eq!(
            extract_value(&array, 0)?,
            rusqlite::types::Value::Integer(i64::MAX)
        );
        assert!(matches!(
            extract_value(&array, 1),
            Err(GpkgError::ValueOutOfRange { target: "i64" })
        ));
        Ok(())
    }

    #[test]
    fn epsg_crs_is_projjson() -> Result<()> {
        let crs = read_crs(&Gpkg::open_in_memory()?, 4326)?;
        assert_eq!(projjson_id(&crs)["code"], 4326);
        Ok(())
    }

    #[test]
    fn epsg_code_is_taken_from_organization_coordsys_id() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        gpkg.register_srs("Web Mercator", 100001, "epsg", 3857, "undefined", "")?;
        let crs = read_crs(&gpkg, 100001)?;
        assert_eq!(projjson_id(&crs)["code"], 3857);
        Ok(())
    }

    #[test]
    fn srs_id_of_other_organization_is_not_an_epsg_code() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        gpkg.register_srs("Site grid", 3857, "NONE", 3857, LOCAL_WKT, "")?;
        let crs = read_crs(&gpkg, 3857)?;
        assert_eq!(crs, Crs::from_unknown_crs_type(LOCAL_WKT.to_string()));
        Ok(())
    }

    #[test]
    fn crs_without_definition_is_an_authority_code() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        gpkg.register_srs("World Mollweide", 54009, "ESRI", 54009, "undefined", "")?;
        let crs = read_crs(&gpkg, 54009)?;
        assert_eq!(crs, Crs::from_authority_code("ESRI:54009".to_string()));
        Ok(())
    }

    #[test]
    fn undefined_srs_has_no_crs_and_roundtrips() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        assert_eq!(read_crs(&gpkg, 0)?, Crs::default());

        let mut writer = ArrowGpkgWriter::new(&gpkg, "copy")?;
        for batch in ArrowGpkgReader::new(&gpkg, "points", 10)? {
            writer.write(&batch?)?;
        }
        let copy = gpkg.get_layer("copy")?;
        assert_eq!(copy.srs_id(), 0);
        assert_eq!(copy.features()?.len(), 1);
        Ok(())
    }

    #[test]
    fn undefined_cartesian_srs_has_no_crs() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        assert_eq!(read_crs(&gpkg, -1)?, Crs::default());
        Ok(())
    }

    #[test]
    fn unregistered_srs_id_is_an_opaque_srid() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        read_crs(&gpkg, 4326)?;
        gpkg.conn.execute_batch(
            "PRAGMA foreign_keys = OFF; DELETE FROM gpkg_spatial_ref_sys WHERE srs_id = 4326;",
        )?;

        let schema = ArrowGpkgReader::new(&gpkg, "points", 10)?.schema();
        let metadata = Metadata::try_from(schema.field(1))?;
        assert_eq!(metadata.crs(), &Crs::from_srid("4326".to_string()));
        Ok(())
    }

    #[test]
    fn negative_srid_is_not_registered_as_an_epsg_code() -> Result<()> {
        let source = Gpkg::open_in_memory()?;
        read_crs(&source, -1)?;
        source.conn.execute_batch(
            "PRAGMA foreign_keys = OFF; DELETE FROM gpkg_spatial_ref_sys WHERE srs_id = -1;",
        )?;
        let mut reader = ArrowGpkgReader::new(&source, "points", 10)?;
        let batch = reader.next().expect("one batch")?;

        // -1 is not registered
        let err = ArrowGpkgWriter::new(&source, "copy")?
            .write(&batch)
            .expect_err("unregistered srs_id");
        assert!(matches!(
            err,
            GpkgError::MissingSpatialRefSysId { srs_id: -1 }
        ));

        // -1 is registered
        let target = Gpkg::open_in_memory()?;
        ArrowGpkgWriter::new(&target, "copy")?.write(&batch)?;
        assert_eq!(target.get_layer("copy")?.srs_id(), -1);
        Ok(())
    }

    /// A layer and an attribute table with the ids 5, 7, and 20, and a table with a text key.
    fn gpkg_with_keys() -> Result<Gpkg> {
        let gpkg = Gpkg::open_in_memory()?;
        gpkg.conn.execute_batch(
            "INSERT INTO gpkg_contents (table_name, data_type, identifier, srs_id)
             VALUES ('pts', 'features', 'pts', 4326), ('attrs', 'attributes', 'attrs', NULL),
                    ('texts', 'attributes', 'texts', NULL);
             INSERT INTO gpkg_geometry_columns VALUES ('pts', 'geom', 'POINT', 4326, 0, 0);
             -- The key is not the first column.
             CREATE TABLE pts (name TEXT, geom POINT, code INTEGER PRIMARY KEY);
             CREATE TABLE attrs (name TEXT, code INTEGER PRIMARY KEY);
             CREATE TABLE texts (name TEXT, code VARCHAR(36) PRIMARY KEY);
             INSERT INTO pts (name, code) VALUES ('a', 5), ('b', 7), ('c', 20);
             INSERT INTO attrs VALUES ('a', 5), ('b', 7), ('c', 20);
             INSERT INTO texts VALUES ('a', 'x'), ('b', 'y');",
        )?;
        Ok(gpkg)
    }

    fn read_ids(gpkg: &Gpkg, table_name: &str) -> Result<Vec<(i64, String)>> {
        let sql = format!("SELECT fid, name FROM {table_name} ORDER BY fid");
        let mut stmt = gpkg.conn.prepare(&sql)?;
        let rows = stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    fn rows(ids: [i64; 3]) -> Vec<(i64, String)> {
        ids.into_iter()
            .zip(["a", "b", "c"].map(String::from))
            .collect()
    }

    #[test]
    fn primary_key_is_the_first_column() -> Result<()> {
        let gpkg = gpkg_with_keys()?;
        let schemas = [
            (
                ArrowGpkgReader::new(&gpkg, "pts", 2)?.schema(),
                DataType::Int64,
            ),
            (
                ArrowGpkgAttributeReader::new(&gpkg, "attrs", 2)?.schema(),
                DataType::Int64,
            ),
            (
                ArrowGpkgAttributeReader::new(&gpkg, "texts", 2)?.schema(),
                DataType::Utf8,
            ),
        ];
        for (schema, data_type) in schemas {
            assert_eq!(schema.field(0).name(), "code");
            assert_eq!(schema.field(0).data_type(), &data_type);
            assert_eq!(schema.field(1).name(), "name");
            let is_marked = |i| {
                let field: &Field = schema.field(i);
                field.metadata().get(PRIMARY_KEY_METADATA_KEY).is_some()
            };
            assert!(is_marked(0));
            assert!(!is_marked(1));
        }

        let batch = ArrowGpkgReader::new(&gpkg, "pts", 10)?.next().unwrap()?;
        assert_eq!(
            batch.column(0).as_primitive::<Int64Type>().values(),
            &[5, 7, 20]
        );
        let batch = ArrowGpkgAttributeReader::new(&gpkg, "texts", 10)?
            .next()
            .unwrap()?;
        let keys: Vec<_> = batch
            .column(0)
            .as_string::<i32>()
            .iter()
            .flatten()
            .collect();
        assert_eq!(keys, ["x", "y"]);
        Ok(())
    }

    #[test]
    fn copies_keep_the_ids() -> Result<()> {
        let gpkg = gpkg_with_keys()?;
        let mut writer = ArrowGpkgWriter::new(&gpkg, "pts_copy")?;
        for batch in ArrowGpkgReader::new(&gpkg, "pts", 2)? {
            writer.write(&batch?)?;
        }
        let mut writer = ArrowGpkgAttributeWriter::new(&gpkg, "attrs_copy")?;
        for batch in ArrowGpkgAttributeReader::new(&gpkg, "attrs", 2)? {
            writer.write(&batch?)?;
        }

        assert_eq!(read_ids(&gpkg, "pts_copy")?, rows([5, 7, 20]));
        assert_eq!(read_ids(&gpkg, "attrs_copy")?, rows([5, 7, 20]));
        // The key is not stored as a property, too.
        let layer = gpkg.get_layer("pts_copy")?;
        assert_eq!(layer.property_columns().len(), 1);
        // SQLite continues from the last id.
        layer.insert(Point::new(1.0, 2.0), params!["d"])?;
        assert_eq!(read_ids(&gpkg, "pts_copy")?[3].0, 21);
        Ok(())
    }

    #[test]
    fn overlapping_ids_are_an_error_unless_removed() -> Result<()> {
        let gpkg = gpkg_with_keys()?;
        let mut batch = ArrowGpkgReader::new(&gpkg, "pts", 10)?.next().unwrap()?;
        let mut writer = ArrowGpkgWriter::new(&gpkg, "with_ids")?;
        writer.write(&batch)?;
        assert!(matches!(writer.write(&batch), Err(GpkgError::Sql(_))));
        assert_eq!(read_ids(&gpkg, "with_ids")?, rows([5, 7, 20]));

        batch.remove_column(0);
        let mut writer = ArrowGpkgWriter::new(&gpkg, "without_ids")?;
        writer.write(&batch)?;
        writer.write(&batch)?;
        let expected = [rows([1, 2, 3]), rows([4, 5, 6])].concat();
        assert_eq!(read_ids(&gpkg, "without_ids")?, expected);
        Ok(())
    }

    #[test]
    fn text_primary_key_is_copied_as_a_property() -> Result<()> {
        let gpkg = gpkg_with_keys()?;
        let batch = ArrowGpkgAttributeReader::new(&gpkg, "texts", 10)?
            .next()
            .unwrap()?;
        ArrowGpkgAttributeWriter::new(&gpkg, "copy")?.write(&batch)?;

        let rows = gpkg.get_attribute_table("copy")?.rows()?;
        assert_eq!(rows[1].id(), 2);
        assert!(rows[1].properties().iter().eq(params!["y", "b"]));
        Ok(())
    }

    #[test]
    fn only_a_marked_column_is_the_primary_key() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let batch = |field: Field| {
            let ids: ArrayRef = Arc::new(Int64Array::from(vec![Some(10), None]));
            RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![ids]).unwrap()
        };

        let field = Field::new("fid", DataType::Int64, true);
        let err = ArrowGpkgAttributeWriter::new(&gpkg, "unmarked")?
            .write(&batch(field.clone()))
            .expect_err("two columns named fid");
        assert!(err.to_string().contains("duplicate column name"), "{err}");

        // SQLite assigns an id to the null.
        let mut field = Arc::new(field);
        mark_primary_key(&mut field);
        ArrowGpkgAttributeWriter::new(&gpkg, "marked")?
            .write(&batch(Arc::unwrap_or_clone(field)))?;
        let rows = gpkg.get_attribute_table("marked")?.rows()?;
        assert_eq!(
            rows.iter().map(|row| row.id()).collect::<Vec<_>>(),
            [10, 11]
        );
        Ok(())
    }
}
