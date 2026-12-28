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

use crate::ogc_sql::SQL_SELECT_GPKG_SPATIAL_REF_SYS;
use crate::types::{ColumnSpec, ColumnType};
use crate::{Gpkg, GpkgError, ValueRef};
use arrow_array::cast::AsArray;
use arrow_array::{
    Array, BinaryArray, BinaryViewArray, BooleanArray, Float32Array, Float64Array, Int8Array,
    Int16Array, Int32Array, Int64Array, LargeBinaryArray, LargeStringArray, StringArray,
    StringViewArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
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
/// It can be of any type, because the batches don't contain it. SQLite allows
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

/// An Arrow array of one of the types that [`arrow_type_to_column_type`] supports.
///
/// The type is determined once per column, not for every value.
enum ColumnArray<'a> {
    Boolean(&'a BooleanArray),
    Int8(&'a Int8Array),
    Int16(&'a Int16Array),
    Int32(&'a Int32Array),
    Int64(&'a Int64Array),
    UInt8(&'a UInt8Array),
    UInt16(&'a UInt16Array),
    UInt32(&'a UInt32Array),
    UInt64(&'a UInt64Array),
    Float32(&'a Float32Array),
    Float64(&'a Float64Array),
    Utf8(&'a StringArray),
    LargeUtf8(&'a LargeStringArray),
    Utf8View(&'a StringViewArray),
    Binary(&'a BinaryArray),
    LargeBinary(&'a LargeBinaryArray),
    BinaryView(&'a BinaryViewArray),
}

impl<'a> ColumnArray<'a> {
    fn new(array: &'a dyn Array) -> Self {
        use arrow_schema::DataType;
        match array.data_type() {
            DataType::Boolean => Self::Boolean(array.as_boolean()),
            DataType::Int8 => Self::Int8(array.as_primitive()),
            DataType::Int16 => Self::Int16(array.as_primitive()),
            DataType::Int32 => Self::Int32(array.as_primitive()),
            DataType::Int64 => Self::Int64(array.as_primitive()),
            DataType::UInt8 => Self::UInt8(array.as_primitive()),
            DataType::UInt16 => Self::UInt16(array.as_primitive()),
            DataType::UInt32 => Self::UInt32(array.as_primitive()),
            DataType::UInt64 => Self::UInt64(array.as_primitive()),
            DataType::Float32 => Self::Float32(array.as_primitive()),
            DataType::Float64 => Self::Float64(array.as_primitive()),
            DataType::Utf8 => Self::Utf8(array.as_string()),
            DataType::LargeUtf8 => Self::LargeUtf8(array.as_string()),
            DataType::Utf8View => Self::Utf8View(array.as_string_view()),
            DataType::Binary => Self::Binary(array.as_binary()),
            DataType::LargeBinary => Self::LargeBinary(array.as_binary()),
            DataType::BinaryView => Self::BinaryView(array.as_binary_view()),
            // The writers reject the other types from the schema, before they read any value.
            other => unreachable!("unsupported Arrow data type: {other}"),
        }
    }

    /// Borrow the value of a row, to bind it to a parameter.
    fn value(&self, row_idx: usize) -> crate::Result<rusqlite::types::ValueRef<'a>> {
        use rusqlite::types::ValueRef;

        macro_rules! value {
            ($array:expr, $value:ident => $to_value_ref:expr) => {
                if $array.is_null(row_idx) {
                    ValueRef::Null
                } else {
                    let $value = $array.value(row_idx);
                    $to_value_ref
                }
            };
        }

        Ok(match *self {
            Self::Boolean(a) => value!(a, v => ValueRef::Integer(v.into())),
            Self::Int8(a) => value!(a, v => ValueRef::Integer(v.into())),
            Self::Int16(a) => value!(a, v => ValueRef::Integer(v.into())),
            Self::Int32(a) => value!(a, v => ValueRef::Integer(v.into())),
            Self::Int64(a) => value!(a, v => ValueRef::Integer(v)),
            Self::UInt8(a) => value!(a, v => ValueRef::Integer(v.into())),
            Self::UInt16(a) => value!(a, v => ValueRef::Integer(v.into())),
            Self::UInt32(a) => value!(a, v => ValueRef::Integer(v.into())),
            Self::UInt64(a) => value!(a, v => ValueRef::Integer(
                i64::try_from(v).map_err(|_| GpkgError::ValueOutOfRange { target: "i64" })?
            )),
            Self::Float32(a) => value!(a, v => ValueRef::Real(v.into())),
            Self::Float64(a) => value!(a, v => ValueRef::Real(v)),
            Self::Utf8(a) => value!(a, v => ValueRef::Text(v.as_bytes())),
            Self::LargeUtf8(a) => value!(a, v => ValueRef::Text(v.as_bytes())),
            Self::Utf8View(a) => value!(a, v => ValueRef::Text(v.as_bytes())),
            Self::Binary(a) => value!(a, v => ValueRef::Blob(v)),
            Self::LargeBinary(a) => value!(a, v => ValueRef::Blob(v)),
            Self::BinaryView(a) => value!(a, v => ValueRef::Blob(v)),
        })
    }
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
    use super::ColumnArray;
    use crate::params;
    use crate::types::DimensionSpec;
    use crate::{ArrowGpkgReader, ArrowGpkgWriter, Gpkg, GpkgError, Result};
    use arrow_array::{RecordBatchReader, UInt64Array};
    use geo_types::Point;
    use geoarrow_schema::{Crs, CrsType, Metadata};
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

        Ok(Metadata::try_from(schema.field(0))?.crs().clone())
    }

    fn projjson_id(crs: &Crs) -> &serde_json::Value {
        assert_eq!(crs.crs_type(), Some(CrsType::Projjson));
        &crs.crs_value().expect("crs")["id"]
    }

    #[test]
    fn column_array_rejects_uint64_above_i64_max() -> Result<()> {
        let max = i64::MAX as u64;
        let array = UInt64Array::from(vec![max, max + 1]);
        let column = ColumnArray::new(&array);
        assert_eq!(
            column.value(0)?,
            rusqlite::types::ValueRef::Integer(i64::MAX)
        );
        assert!(matches!(
            column.value(1),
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
        let metadata = Metadata::try_from(schema.field(0))?;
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
}
