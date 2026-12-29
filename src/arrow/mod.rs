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
//! ## Values of another type than the column
//!
//! SQLite allows a column to have values of another type than the declared one, while an Arrow
//! column has only one type. The readers convert such a value if nothing is lost:
//!
//! - Integer column: a floating point number that is whole and fits in `i64`.
//! - Floating point column: an integer. One above 2^53 is rounded to the nearest `f64`.
//! - Boolean column: any integer. 0 is `false`, and the others are `true`, as in SQLite.
//! - BLOB column: a text, as its UTF-8 bytes.
//!
//! Any other value (e.g., `1.5` in an integer column) is reported as
//! [`GpkgError::InvalidArrowValue`], not replaced with a null. It has the name of the column, which
//! can be left out with [`ArrowGpkgReader::new_with_columns`].
//!
//! ## Dates and date-times
//!
//! GeoPackage stores them as texts. The readers return a `DATE` column as `Date32`, and a `DATETIME`
//! column as `Timestamp(Microsecond, "UTC")`. The writers store a `Date32` column as `DATE`, and a
//! `Timestamp` one of any unit as `DATETIME`.
//!
//! The readers also accept the other forms of ISO 8601 that files written by other tools have:
//!
//! - A time without seconds, or with up to 6 digits of fractional seconds.
//! - A space instead of `T`, as in `CURRENT_TIMESTAMP` of SQLite.
//! - An offset other than `Z`. The time is converted to UTC. Without an offset, it is in UTC, as in
//!   SQLite.
//! - A date in a `DATETIME` column, which is at midnight, and a date-time at midnight in a `DATE` one.
//!
//! A leap second (`:60`) is read as `:59`. Any other text, and a number, is reported as
//! [`GpkgError::InvalidArrowValue`].
//!
//! `DATETIME` is always in UTC, so the writers don't keep the time zone of a `Timestamp` column, only
//! the instant. One without a time zone is regarded as UTC. A value that GeoPackage cannot represent
//! is reported as [`GpkgError::UnsupportedArrowValue`]: a year not between 0 and 9999, or a time more
//! precise than a millisecond.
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

mod array_builder;
pub mod attribute_reader;
pub mod attribute_writer;
mod batch_reader;
mod datetime;
pub mod reader;
pub mod writer;

use crate::ogc_sql::SQL_SELECT_GPKG_SPATIAL_REF_SYS;
use crate::types::{ColumnSpec, ColumnType};
use crate::{Gpkg, GpkgError};
use arrow_array::cast::AsArray;
use arrow_array::types::{
    TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
    TimestampSecondType,
};
use arrow_array::{
    Array, BinaryArray, BinaryViewArray, BooleanArray, Float32Array, Float64Array, Int8Array,
    Int16Array, Int32Array, Int64Array, LargeBinaryArray, LargeStringArray, StringArray,
    StringViewArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use geoarrow_array::builder::WkbBuilder;
use geoarrow_schema::{Crs, Metadata, WkbType};
use rusqlite::OptionalExtension;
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

/// The column spec to read a primary key as. SQLite doesn't enforce the declared type of a key
/// other than `INTEGER PRIMARY KEY`, and a value of another type (e.g., a binary UUID in a
/// `VARCHAR` key) must not make the whole table unreadable. So, a text key is read like a
/// `ColumnType::Other` column, which is also a string but accepts any value.
fn primary_key_to_read(primary_key: &ColumnSpec) -> ColumnSpec {
    let column_type = match primary_key.column_type {
        ColumnType::Varchar | ColumnType::Date | ColumnType::Datetime => ColumnType::Other,
        column_type => column_type,
    };
    ColumnSpec {
        name: primary_key.name.clone(),
        column_type,
    }
}

/// Mark a field as the primary key, so that the writers can tell it from the property columns.
fn mark_primary_key(field: &mut arrow_schema::Field) {
    field
        .metadata_mut()
        .insert(PRIMARY_KEY_METADATA_KEY, "true");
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

/// Check that all the rows of a batch have an id, if it has the primary key.
///
/// SQLite would assign an id to a null, but it could be one that a later row has.
fn check_primary_key_values(batch: &arrow_array::RecordBatch) -> crate::Result<()> {
    if let Some(index) = primary_key_index(batch.schema_ref())
        && batch.column(index).null_count() > 0
    {
        return Err(GpkgError::InvalidPrimaryKeyColumn {
            column: batch.schema_ref().field(index).name().clone(),
            reason:
                "the primary key contains nulls; remove the column to let SQLite assign the ids"
                    .to_string(),
        });
    }
    Ok(())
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
        DataType::Date32 => Some(ColumnType::Date),
        DataType::Timestamp(..) => Some(ColumnType::Datetime),
        _ => None,
    }
}

/// The property column to store an Arrow column as.
fn field_to_column_spec(field: &arrow_schema::Field) -> crate::Result<ColumnSpec> {
    // SQLite ignores the case of column names.
    if field.name().eq_ignore_ascii_case("fid") {
        return Err(GpkgError::InvalidPrimaryKeyColumn {
            column: field.name().clone(),
            reason:
                "the primary key of the new table has the same name; remove or rename the column"
                    .to_string(),
        });
    }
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
/// `Utf8` and `LargeUtf8`) can be mixed. Nullability and metadata don't matter, except which column
/// is the primary key.
///
/// The type of the geometry column, if any, is not checked, because it depends on the encoding.
fn check_same_columns(
    expected: &arrow_schema::Schema,
    actual: &arrow_schema::Schema,
    geom_index: Option<usize>,
) -> crate::Result<()> {
    let mismatch = |reason| Err(crate::GpkgError::ArrowSchemaMismatch { reason });

    let primary_keys = [expected, actual].map(primary_key_index);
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
    // Otherwise, ids would be stored as a property, or the other way around.
    if primary_keys[0] != primary_keys[1] {
        let describe = |index: Option<usize>| match index {
            Some(i) => format!("column '{}' as the primary key", expected[i].name()),
            None => "no primary key".to_string(),
        };
        return mismatch(format!(
            "expected {}, got {}",
            describe(primary_keys[0]),
            describe(primary_keys[1])
        ));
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
            column: row.as_ref().column_name(index)?.to_string(),
            expected: "non-NULL primary key",
            actual: "NULL",
        }),
        key => Ok(key),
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
    /// The dates or the timestamps, converted to the texts to store.
    Datetime(StringArray),
}

impl<'a> ColumnArray<'a> {
    /// `column` is the name of the column, for the error.
    fn new(column: &str, array: &'a dyn Array) -> crate::Result<Self> {
        use arrow_schema::{DataType, TimeUnit};
        Ok(match array.data_type() {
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
            DataType::Date32 => {
                Self::Datetime(datetime::date32_to_text(column, array.as_primitive())?)
            }
            DataType::Timestamp(unit, _) => Self::Datetime(match unit {
                TimeUnit::Second => {
                    datetime::timestamp_to_text::<TimestampSecondType>(column, array.as_primitive())
                }
                TimeUnit::Millisecond => datetime::timestamp_to_text::<TimestampMillisecondType>(
                    column,
                    array.as_primitive(),
                ),
                TimeUnit::Microsecond => datetime::timestamp_to_text::<TimestampMicrosecondType>(
                    column,
                    array.as_primitive(),
                ),
                TimeUnit::Nanosecond => datetime::timestamp_to_text::<TimestampNanosecondType>(
                    column,
                    array.as_primitive(),
                ),
            }?),
            // The writers reject the other types from the schema, before they read any value.
            other => unreachable!("unsupported Arrow data type: {other}"),
        })
    }

    /// Borrow the value of a row, to bind it to a parameter.
    fn value(&self, row_idx: usize) -> crate::Result<rusqlite::types::ValueRef<'_>> {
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

        Ok(match self {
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
            Self::Datetime(a) => value!(a, v => ValueRef::Text(v.as_bytes())),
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
    use super::{ColumnArray, PRIMARY_KEY_METADATA_KEY, mark_primary_key};
    use crate::params;
    use crate::types::DimensionSpec;
    use crate::{
        ArrowGpkgAttributeReader, ArrowGpkgAttributeWriter, ArrowGpkgReader, ArrowGpkgWriter, Gpkg,
        GpkgError, Result,
    };
    use arrow_array::cast::AsArray;
    use arrow_array::types::Int64Type;
    use arrow_array::{
        Array, Int64Array, RecordBatch, RecordBatchReader, TimestampMicrosecondArray,
        TimestampNanosecondArray, TimestampSecondArray, UInt64Array,
    };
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
    fn column_array_rejects_uint64_above_i64_max() -> Result<()> {
        let max = i64::MAX as u64;
        let array = UInt64Array::from(vec![max, max + 1]);
        let column = ColumnArray::new("col", &array)?;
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
                field.metadata().contains_key(PRIMARY_KEY_METADATA_KEY)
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

    /// A batch of one integer column.
    fn id_batch(field: &Field, ids: Vec<Option<i64>>) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![field.clone()]));
        RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(ids))]).expect("valid batch")
    }

    fn marked(mut field: Field) -> Field {
        mark_primary_key(&mut field);
        field
    }

    #[test]
    fn only_a_marked_column_is_the_primary_key() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        for name in ["fid", "FID"] {
            let field = Field::new(name, DataType::Int64, true);
            let err = ArrowGpkgAttributeWriter::new(&gpkg, "unmarked")?
                .write(&id_batch(&field, vec![Some(10)]))
                .expect_err("two columns named fid");
            assert!(
                matches!(&err, GpkgError::InvalidPrimaryKeyColumn { column, .. } if column == name),
                "{err:?}"
            );

            let table_name = if name == "fid" { "lower" } else { "upper" };
            ArrowGpkgAttributeWriter::new(&gpkg, table_name)?
                .write(&id_batch(&marked(field), vec![Some(10)]))?;
            let rows = gpkg.get_attribute_table(table_name)?.rows()?;
            assert_eq!(rows[0].id(), 10);
        }
        Ok(())
    }

    #[test]
    fn text_primary_key_named_fid_is_an_error_unless_removed() -> Result<()> {
        let gpkg = gpkg_with_keys()?;
        gpkg.conn
            .execute_batch("ALTER TABLE texts RENAME COLUMN code TO fid")?;
        let mut batch = ArrowGpkgAttributeReader::new(&gpkg, "texts", 10)?
            .next()
            .unwrap()?;
        let mut writer = ArrowGpkgAttributeWriter::new(&gpkg, "copy")?;
        let err = writer.write(&batch).expect_err("a text key named fid");
        assert!(
            matches!(&err, GpkgError::InvalidPrimaryKeyColumn { column, .. } if column == "fid"),
            "{err:?}"
        );

        batch.remove_column(0);
        writer.write(&batch)?;
        assert_eq!(read_ids(&gpkg, "copy")?, rows([1, 2, 3])[..2]);
        Ok(())
    }

    #[test]
    fn null_ids_are_an_error_unless_removed() -> Result<()> {
        let gpkg = gpkg_with_keys()?;
        // Not an alias of the rowid, so it can be NULL.
        gpkg.conn.execute_batch(
            "DROP TABLE pts;
             DROP TABLE attrs;
             CREATE TABLE pts (id INT PRIMARY KEY, geom POINT, name TEXT);
             CREATE TABLE attrs (id INT PRIMARY KEY, name TEXT);
             INSERT INTO pts (id, name) VALUES (NULL, 'a'), (1, 'b');
             INSERT INTO attrs VALUES (NULL, 'a'), (1, 'b');",
        )?;
        let is_null_error = |err: &GpkgError| matches!(err, GpkgError::InvalidPrimaryKeyColumn { column, .. } if column == "id");

        let mut batch = ArrowGpkgReader::new(&gpkg, "pts", 10)?.next().unwrap()?;
        let mut writer = ArrowGpkgWriter::new(&gpkg, "pts_copy")?;
        let err = writer.write(&batch).expect_err("a null id");
        assert!(is_null_error(&err), "{err:?}");
        batch.remove_column(0);
        writer.write(&batch)?;
        assert_eq!(read_ids(&gpkg, "pts_copy")?, rows([1, 2, 3])[..2]);

        let mut batch = ArrowGpkgAttributeReader::new(&gpkg, "attrs", 10)?
            .next()
            .unwrap()?;
        let mut writer = ArrowGpkgAttributeWriter::new(&gpkg, "attrs_copy")?;
        let err = writer.write(&batch).expect_err("a null id");
        assert!(is_null_error(&err), "{err:?}");
        batch.remove_column(0);
        writer.write(&batch)?;
        assert_eq!(read_ids(&gpkg, "attrs_copy")?, rows([1, 2, 3])[..2]);
        Ok(())
    }

    #[test]
    fn text_primary_key_can_have_values_of_other_types() -> Result<()> {
        let gpkg = gpkg_with_keys()?;
        gpkg.conn.execute_batch(
            "INSERT INTO texts VALUES ('c', x'00AF');
             DROP TABLE pts;
             CREATE TABLE pts (code VARCHAR(36) PRIMARY KEY, geom POINT, name TEXT);
             INSERT INTO pts (code, name) VALUES ('x', 'a'), ('y', 'b'), (x'00AF', 'c');",
        )?;

        // One row per batch, so that the BLOB is also used to find the next batch.
        let batches = ArrowGpkgReader::new(&gpkg, "pts", 1)?
            .chain(ArrowGpkgAttributeReader::new(&gpkg, "texts", 1)?)
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let keys: Vec<_> = batches
            .iter()
            .flat_map(|batch| batch.column(0).as_string::<i32>().iter().flatten())
            .collect();
        assert_eq!(keys, ["x", "y", "00AF", "x", "y", "00AF"]);
        Ok(())
    }

    #[test]
    fn batches_with_another_primary_key_are_rejected() -> Result<()> {
        let gpkg = gpkg_with_keys()?;
        let unmarked_field = Field::new("code", DataType::Int64, true);
        let marked_field = marked(unmarked_field.clone());
        for (i, (first, second)) in [
            (&unmarked_field, &marked_field),
            (&marked_field, &unmarked_field),
        ]
        .into_iter()
        .enumerate()
        {
            let table_name = format!("attrs_{i}");
            let mut writer = ArrowGpkgAttributeWriter::new(&gpkg, &table_name)?;
            writer.write(&id_batch(first, vec![Some(5)]))?;
            let err = writer
                .write(&id_batch(second, vec![Some(7)]))
                .expect_err("another primary key");
            assert!(
                matches!(&err, GpkgError::ArrowSchemaMismatch { reason } if reason.contains("primary key")),
                "{err:?}"
            );
            assert_eq!(gpkg.get_attribute_table(&table_name)?.rows()?.len(), 1);
        }

        // The same for a layer
        let batch = ArrowGpkgReader::new(&gpkg, "pts", 10)?.next().unwrap()?;
        let mut fields = batch.schema_ref().fields().to_vec();
        Arc::make_mut(&mut fields[0]).set_metadata(std::collections::HashMap::new());
        let schema = Arc::new(Schema::new(fields));
        let unmarked_batch = RecordBatch::try_new(schema, batch.columns().to_vec())?;
        let mut writer = ArrowGpkgWriter::new(&gpkg, "layer")?;
        writer.write(&unmarked_batch)?;
        let err = writer.write(&batch).expect_err("another primary key");
        assert!(
            matches!(err, GpkgError::ArrowSchemaMismatch { .. }),
            "{err:?}"
        );
        assert_eq!(read_ids(&gpkg, "layer")?, rows([1, 2, 3]));
        Ok(())
    }

    /// The columns `d` and `dt` of a table. The first row is their declared types.
    fn read_dates(gpkg: &Gpkg, table_name: &str) -> Result<Vec<[Option<String>; 2]>> {
        let sql = format!(
            "SELECT (SELECT type FROM pragma_table_info('{table_name}') WHERE name = 'd'),
                    (SELECT type FROM pragma_table_info('{table_name}') WHERE name = 'dt')
             UNION ALL SELECT d, dt FROM (SELECT * FROM {table_name} ORDER BY fid)"
        );
        let mut stmt = gpkg.conn.prepare(&sql)?;
        let rows = stmt.query_map([], |row| Ok([row.get(0)?, row.get(1)?]))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    #[test]
    fn copy_keeps_date_and_datetime_columns() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        gpkg.conn.execute_batch(
            "INSERT INTO gpkg_contents (table_name, data_type, identifier, srs_id)
             VALUES ('pts', 'features', 'pts', 4326), ('attrs', 'attributes', 'attrs', NULL);
             INSERT INTO gpkg_geometry_columns VALUES ('pts', 'geom', 'POINT', 4326, 0, 0);
             CREATE TABLE pts (fid INTEGER PRIMARY KEY, geom POINT, d DATE, dt DATETIME);
             CREATE TABLE attrs (fid INTEGER PRIMARY KEY, d DATE, dt DATETIME);
             INSERT INTO attrs (d, dt) VALUES
                 ('2024-01-15', '2024-01-15T10:30:00.120Z'),
                 ('0000-01-01', '0000-01-01T00:00:00.000Z'),
                 ('9999-12-31', '9999-12-31T23:59:59.999Z'),
                 (NULL, NULL);
             INSERT INTO pts (d, dt) SELECT d, dt FROM attrs;",
        )?;

        let mut writer = ArrowGpkgWriter::new(&gpkg, "pts_copy")?;
        for batch in ArrowGpkgReader::new(&gpkg, "pts", 3)? {
            writer.write(&batch?)?;
        }
        let mut writer = ArrowGpkgAttributeWriter::new(&gpkg, "attrs_copy")?;
        for batch in ArrowGpkgAttributeReader::new(&gpkg, "attrs", 3)? {
            writer.write(&batch?)?;
        }

        let expected = read_dates(&gpkg, "attrs")?;
        assert_eq!(
            expected[0],
            ["DATE", "DATETIME"].map(|v| Some(v.to_string()))
        );
        assert_eq!(expected.len(), 5);
        assert_eq!(read_dates(&gpkg, "pts_copy")?, expected);
        assert_eq!(read_dates(&gpkg, "attrs_copy")?, expected);
        Ok(())
    }

    #[test]
    fn timestamps_of_any_unit_and_time_zone_can_be_mixed() -> Result<()> {
        let gpkg = Gpkg::open_in_memory()?;
        let mut writer = ArrowGpkgAttributeWriter::new(&gpkg, "attrs")?;
        let arrays: [arrow_array::ArrayRef; 3] = [
            Arc::new(TimestampSecondArray::from(vec![1_705_314_600])),
            Arc::new(
                TimestampNanosecondArray::from(vec![1_705_314_600_000_000_000])
                    .with_timezone("Asia/Tokyo"),
            ),
            // GeoPackage doesn't have microseconds.
            Arc::new(TimestampMicrosecondArray::from(vec![1_705_314_600_000_001])),
        ];
        let [first, second, third] = arrays.map(|array| {
            let field = Field::new("dt", array.data_type().clone(), true);
            RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![array])
        });
        writer.write(&first?)?;
        writer.write(&second?)?;
        let error = writer.write(&third?).expect_err("microseconds");
        assert!(
            matches!(&error, GpkgError::UnsupportedArrowValue { column, .. } if column == "dt"),
            "{error:?}"
        );

        let values: Vec<String> = gpkg
            .get_attribute_table("attrs")?
            .rows()?
            .iter()
            .map(|row| row.property("dt").expect("dt").try_into())
            .collect::<Result<_>>()?;
        assert_eq!(values, ["2024-01-15T10:30:00.000Z"; 2]);
        Ok(())
    }
}
