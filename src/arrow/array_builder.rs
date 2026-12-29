use std::fmt::Write;

use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Date32Builder, Float64Builder, Int64Builder, StringBuilder,
    TimestampMicrosecondBuilder,
};
use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef};
use arrow_schema::{DataType, Field};
use geoarrow_array::{GeoArrowArray, builder::WkbBuilder};
use geoarrow_schema::WkbType;

use super::datetime;
use crate::error::{GpkgError, Result};
use crate::gpkg::gpkg_geometry_to_wkb_bytes;
use crate::{ColumnSpec, ColumnType, ValueRef};

/// Builds the Arrow array of a column from the values that SQLite returns.
pub(super) enum ArrayBuilder {
    Boolean(BooleanBuilder),
    Varchar(StringBuilder),
    Double(Float64Builder),
    Integer(Int64Builder),
    Blob(BinaryBuilder),
    Date(Date32Builder),
    Datetime(TimestampMicrosecondBuilder),
    /// A `ColumnType::Other` column, whose values are converted to strings.
    Other(StringBuilder),
    // Note: Since WkbBuilder doesn't implement ArrayBuilder trait, we cannot use Box<dyn ArrayBuilder> to unify this
    Geometry(WkbBuilder<i32>),
}

impl ArrayBuilder {
    /// Create a builder for a column.
    ///
    /// `wkb_type` is the type to build a geometry column as. If it is `None`, a geometry becomes a
    /// plain BLOB.
    ///
    /// `capacity` is the number of values to reserve memory for, and `value_bytes` is their total
    /// size if they are texts, BLOBs, or geometries. If it is `None`, they are assumed to be short.
    pub(super) fn new(
        column_type: ColumnType,
        wkb_type: Option<&WkbType>,
        capacity: usize,
        value_bytes: Option<usize>,
    ) -> Self {
        /// The size of a point in WKB.
        const POINT_SIZE: usize = 21;

        let n_bytes = value_bytes.unwrap_or(8 * capacity);
        let string_builder = || StringBuilder::with_capacity(capacity, n_bytes);
        let blob_builder = || BinaryBuilder::with_capacity(capacity, n_bytes);
        match column_type {
            ColumnType::Boolean => Self::Boolean(BooleanBuilder::with_capacity(capacity)),
            ColumnType::Varchar => Self::Varchar(string_builder()),
            ColumnType::Date => Self::Date(Date32Builder::with_capacity(capacity)),
            ColumnType::Datetime => Self::Datetime(
                TimestampMicrosecondBuilder::with_capacity(capacity)
                    .with_data_type(datetime::timestamp_data_type()),
            ),
            ColumnType::Other => Self::Other(string_builder()),
            ColumnType::Double => Self::Double(Float64Builder::with_capacity(capacity)),
            ColumnType::Integer => Self::Integer(Int64Builder::with_capacity(capacity)),
            ColumnType::Blob => Self::Blob(blob_builder()),
            ColumnType::Geometry => match wkb_type {
                Some(wkb_type) => {
                    let n_bytes = value_bytes.unwrap_or(POINT_SIZE * capacity);
                    Self::Geometry(super::wkb_builder(wkb_type, capacity, n_bytes))
                }
                None => Self::Blob(blob_builder()),
            },
        }
    }

    /// Append a value.
    ///
    /// SQLite allows a value of another type than the declared one. It is converted if nothing is
    /// lost, and an error otherwise. `column` is the name of the column, for the error.
    #[inline]
    pub(super) fn push(&mut self, column: &str, value: ValueRef<'_>) -> Result<()> {
        let invalid = |expected| {
            Err(GpkgError::InvalidArrowValue {
                column: column.to_string(),
                expected,
                actual: value.describe(),
            })
        };
        match self {
            Self::Boolean(builder) => match value.try_into() {
                Ok(v) => builder.append_option(v),
                Err(_) => return invalid("INTEGER or NULL"),
            },
            Self::Varchar(builder) => match value {
                ValueRef::Null => builder.append_null(),
                ValueRef::Text(t) => builder.append_value(t),
                // SQLite stores a number in a text column as a text.
                _ => return invalid("TEXT or NULL"),
            },
            // NUMERIC and DECIMAL columns store whole numbers as integers, which convert to `f64`.
            Self::Double(builder) => match value.try_into() {
                Ok(v) => builder.append_option(v),
                Err(_) => return invalid("REAL, INTEGER, or NULL"),
            },
            Self::Integer(builder) => match value {
                ValueRef::Null => builder.append_null(),
                ValueRef::Integer(i) => builder.append_value(i),
                // SQLite keeps a large whole number (e.g., 1e16) as REAL.
                ValueRef::Real(f) if is_whole_i64(f) => builder.append_value(f as i64),
                _ => return invalid("whole number or NULL"),
            },
            Self::Blob(builder) => match value {
                ValueRef::Null => builder.append_null(),
                ValueRef::Blob(b) => builder.append_value(b),
                ValueRef::Text(t) => builder.append_value(t),
                _ => return invalid("BLOB, TEXT, or NULL"),
            },
            // A number is an error, because it can be a year, a Julian day, a Unix time, and so on.
            Self::Date(builder) => match value {
                ValueRef::Null => builder.append_null(),
                ValueRef::Text(t) if let Some(days) = datetime::parse_date32(t) => {
                    builder.append_value(days);
                }
                _ => return invalid("date (YYYY-MM-DD) or NULL"),
            },
            Self::Datetime(builder) => match value {
                ValueRef::Null => builder.append_null(),
                ValueRef::Text(t) if let Some(micros) = datetime::parse_timestamp(t) => {
                    builder.append_value(micros);
                }
                _ => return invalid("date-time (YYYY-MM-DDTHH:MM:SS.SSSZ) or NULL"),
            },
            Self::Other(builder) => append_as_string(builder, value),
            Self::Geometry(builder) => match value {
                ValueRef::Null => builder.push_wkb(None)?,
                ValueRef::Blob(b) => builder.push_wkb(Some(gpkg_geometry_to_wkb_bytes(b)?))?,
                _ => return invalid("BLOB or NULL"),
            },
        }
        Ok(())
    }

    pub(super) fn finish(self) -> ArrayRef {
        // The methods of the trait return an `ArrayRef`, unlike the inherent ones.
        fn finish(mut builder: impl arrow_array::builder::ArrayBuilder) -> ArrayRef {
            builder.finish()
        }

        match self {
            Self::Boolean(builder) => finish(builder),
            Self::Varchar(builder) | Self::Other(builder) => finish(builder),
            Self::Double(builder) => finish(builder),
            Self::Integer(builder) => finish(builder),
            Self::Blob(builder) => finish(builder),
            Self::Date(builder) => finish(builder),
            Self::Datetime(builder) => finish(builder),
            Self::Geometry(builder) => builder.finish().into_array_ref(),
        }
    }
}

/// The total size of the values of an array that [`ArrayBuilder`] built. `None` if they have a fixed
/// size.
pub(super) fn value_bytes(array: &dyn Array) -> Option<usize> {
    match array.data_type() {
        DataType::Utf8 => Some(array.as_string::<i32>().value_data().len()),
        DataType::Binary => Some(array.as_binary::<i32>().value_data().len()),
        _ => None,
    }
}

/// The Arrow field of a column. The type must match the array that [`ArrayBuilder::new`] builds.
pub(super) fn column_spec_to_field(spec: &ColumnSpec, wkb_type: Option<&WkbType>) -> Field {
    let data_type = match spec.column_type {
        ColumnType::Boolean => DataType::Boolean,
        ColumnType::Varchar | ColumnType::Other => DataType::Utf8,
        ColumnType::Date => DataType::Date32,
        ColumnType::Datetime => datetime::timestamp_data_type(),
        ColumnType::Double => DataType::Float64,
        ColumnType::Integer => DataType::Int64,
        ColumnType::Blob => DataType::Binary,
        ColumnType::Geometry => match wkb_type {
            Some(wkb_type) => return super::wkb_field(&spec.name, wkb_type),
            None => DataType::Binary,
        },
    };
    Field::new(&spec.name, data_type, true)
}

/// Whether a floating point number is equal to an `i64`.
fn is_whole_i64(f: f64) -> bool {
    // `i64::MAX` is not a `f64`, but the number after it, 2^63, is.
    const MIN: f64 = i64::MIN as f64;
    f.fract() == 0.0 && (MIN..-MIN).contains(&f)
}

/// Append a value of any type as a string. A BLOB is in hexadecimal, as `hex()` of SQLite returns it.
fn append_as_string(builder: &mut StringBuilder, value: ValueRef<'_>) {
    const INFALLIBLE: &str = "writing to a StringBuilder never fails";
    match value {
        ValueRef::Null => return builder.append_null(),
        ValueRef::Text(t) => return builder.append_value(t),
        ValueRef::Integer(i) => write!(builder, "{i}").expect(INFALLIBLE),
        // `{:?}` keeps `.0`, and uses an exponent for very large and small numbers.
        ValueRef::Real(f) => write!(builder, "{f:?}").expect(INFALLIBLE),
        ValueRef::Blob(b) => {
            const DIGITS: &[u8; 16] = b"0123456789ABCDEF";
            for byte in b {
                for digit in [byte >> 4, byte & 0xF] {
                    let digit = DIGITS[usize::from(digit)] as char;
                    builder.write_char(digit).expect(INFALLIBLE);
                }
            }
        }
    }
    // This ends the value written above.
    builder.append_value("");
}

#[cfg(test)]
mod tests {
    use super::ArrayBuilder;
    use crate::{
        ArrowGpkgAttributeReader, ArrowGpkgReader, ColumnType, Gpkg, GpkgError, Result, ValueRef,
    };
    use arrow_array::cast::AsArray;
    use arrow_array::types::Int64Type;
    use arrow_array::{
        ArrayRef, BinaryArray, BooleanArray, Date32Array, Float64Array, Int64Array, RecordBatch,
        TimestampMicrosecondArray,
    };
    use arrow_schema::ArrowError;
    use std::sync::Arc;

    fn build(column_type: ColumnType, values: &[ValueRef<'_>]) -> Result<ArrayRef> {
        let mut builder = ArrayBuilder::new(column_type, None, values.len(), None);
        for value in values {
            builder.push("col", *value)?;
        }
        Ok(builder.finish())
    }

    /// The first batch of a layer and of an attribute table, both with a column `col` of the type
    /// and the values.
    fn read_both(
        column_type: &str,
        values: &str,
    ) -> Result<[std::result::Result<RecordBatch, ArrowError>; 2]> {
        let gpkg = Gpkg::open_in_memory()?;
        gpkg.conn.execute_batch(&format!(
            "INSERT INTO gpkg_contents (table_name, data_type, identifier, srs_id)
             VALUES ('pts', 'features', 'pts', 4326), ('attrs', 'attributes', 'attrs', NULL);
             INSERT INTO gpkg_geometry_columns VALUES ('pts', 'geom', 'POINT', 4326, 0, 0);
             CREATE TABLE pts (fid INTEGER PRIMARY KEY, geom POINT, col {column_type});
             CREATE TABLE attrs (fid INTEGER PRIMARY KEY, col {column_type});
             INSERT INTO pts (col) VALUES {values};
             INSERT INTO attrs (col) VALUES {values};"
        ))?;
        Ok([
            ArrowGpkgReader::new(&gpkg, "pts", 10)?.next().unwrap(),
            ArrowGpkgAttributeReader::new(&gpkg, "attrs", 10)?
                .next()
                .unwrap(),
        ])
    }

    #[test]
    fn readers_convert_values_of_another_type() -> Result<()> {
        let cases: [(&str, &str, ArrayRef); 6] = [
            // SQLite converts 2.0 to an integer by itself, but not 1e16.
            (
                "INTEGER",
                "(1), (2.0), (1e16), (NULL)",
                Arc::new(Int64Array::from(vec![
                    Some(1),
                    Some(2),
                    Some(10_000_000_000_000_000),
                    None,
                ])),
            ),
            (
                "NUMERIC",
                "(1), (2.5), (NULL)",
                Arc::new(Float64Array::from(vec![Some(1.0), Some(2.5), None])),
            ),
            (
                "BOOLEAN",
                "(0), (1), (2), (-1), (NULL)",
                Arc::new(BooleanArray::from(vec![
                    Some(false),
                    Some(true),
                    Some(true),
                    Some(true),
                    None,
                ])),
            ),
            (
                "DATE",
                "('2024-01-15'), ('2024-01-15T00:00:00Z'), (NULL)",
                Arc::new(Date32Array::from(vec![Some(19_737), Some(19_737), None])),
            ),
            (
                "DATETIME",
                "('2024-01-15T10:30:00.000Z'), ('2024-01-15 10:30:00'),
                 ('2024-01-15T19:30:00.000001+09:00'), (NULL)",
                Arc::new(
                    TimestampMicrosecondArray::from(vec![
                        Some(1_705_314_600_000_000),
                        Some(1_705_314_600_000_000),
                        Some(1_705_314_600_000_001),
                        None,
                    ])
                    .with_timezone("UTC"),
                ),
            ),
            (
                "BLOB",
                "(x'00FF'), ('text'), (NULL)",
                Arc::new(BinaryArray::from(vec![
                    Some(&[0x00, 0xFF][..]),
                    Some(b"text"),
                    None,
                ])),
            ),
        ];
        for (column_type, values, expected) in cases {
            for batch in read_both(column_type, values)? {
                assert_eq!(&batch?["col"], &expected, "{column_type}");
            }
        }
        Ok(())
    }

    #[test]
    fn readers_reject_values_that_cannot_be_converted() -> Result<()> {
        for (column_type, value, expected_actual) in [
            ("INTEGER", "1.5", "REAL 1.5"),
            ("INTEGER", "'text'", r#"TEXT "text""#),
            ("INTEGER", "x'00'", "BLOB of length 1"),
            ("BOOLEAN", "0.5", "REAL 0.5"),
            ("BOOLEAN", "'true'", r#"TEXT "true""#),
            ("DOUBLE", "'text'", r#"TEXT "text""#),
            ("TEXT", "x'00'", "BLOB of length 1"),
            ("DATE", "'2024/01/15'", r#"TEXT "2024/01/15""#),
            // The time would be lost.
            (
                "DATE",
                "'2024-01-15T10:30:00Z'",
                r#"TEXT "2024-01-15T10:30:00Z""#,
            ),
            // SQLite stores this as a number.
            ("DATE", "'2024'", "INTEGER 2024"),
            ("DATE", "0.5", "REAL 0.5"),
            ("DATE", "x'00'", "BLOB of length 1"),
            ("DATETIME", "'10:30:00'", r#"TEXT "10:30:00""#),
            // More precise than a microsecond
            (
                "DATETIME",
                "'2024-01-15T10:30:00.1234567Z'",
                r#"TEXT "2024-01-15T10:30:00.1234567Z""#,
            ),
            ("DATETIME", "1705314600", "INTEGER 1705314600"),
            ("BLOB", "1", "INTEGER 1"),
            ("BLOB", "1.5", "REAL 1.5"),
        ] {
            for batch in read_both(column_type, &format!("({value})"))? {
                let Err(ArrowError::ExternalError(error)) = batch else {
                    panic!("{value} in {column_type}: {batch:?}");
                };
                match error.downcast_ref::<GpkgError>() {
                    Some(GpkgError::InvalidArrowValue { column, actual, .. }) => {
                        assert_eq!((column.as_str(), actual.as_str()), ("col", expected_actual));
                    }
                    other => panic!("{value} in {column_type}: {other:?}"),
                }
            }
        }
        Ok(())
    }

    #[test]
    fn only_whole_numbers_in_range_become_integers() -> Result<()> {
        const TWO_POW_63: f64 = 9_223_372_036_854_775_808.0;
        let array = build(
            ColumnType::Integer,
            &[ValueRef::Real(-3.0), ValueRef::Real(-TWO_POW_63)],
        )?;
        assert_eq!(array.as_primitive::<Int64Type>().values(), &[-3, i64::MIN]);

        for value in [TWO_POW_63, 1e300, 0.1, f64::INFINITY, f64::NAN] {
            assert!(matches!(
                build(ColumnType::Integer, &[ValueRef::Real(value)]),
                Err(GpkgError::InvalidArrowValue { actual, .. }) if actual.starts_with("REAL ")
            ));
        }
        Ok(())
    }
}
