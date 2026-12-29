use std::fmt::Write;

use arrow_array::ArrayRef;
use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Float64Builder, Int64Builder, StringBuilder,
};
use arrow_schema::{DataType, Field};
use geoarrow_array::{GeoArrowArray, builder::WkbBuilder};
use geoarrow_schema::WkbType;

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
    pub(super) fn new(
        column_type: ColumnType,
        wkb_type: Option<&WkbType>,
        capacity: usize,
    ) -> Self {
        let string_builder = || StringBuilder::with_capacity(capacity, 8 * capacity);
        let blob_builder = || BinaryBuilder::with_capacity(capacity, 8 * capacity);
        match column_type {
            ColumnType::Boolean => Self::Boolean(BooleanBuilder::with_capacity(capacity)),
            ColumnType::Varchar | ColumnType::Date | ColumnType::Datetime => {
                Self::Varchar(string_builder())
            }
            ColumnType::Other => Self::Other(string_builder()),
            ColumnType::Double => Self::Double(Float64Builder::with_capacity(capacity)),
            ColumnType::Integer => Self::Integer(Int64Builder::with_capacity(capacity)),
            ColumnType::Blob => Self::Blob(blob_builder()),
            ColumnType::Geometry => match wkb_type {
                Some(wkb_type) => Self::Geometry(super::wkb_builder(wkb_type, capacity)),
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
        let invalid_value = |expected, value| Err(invalid_value(column, expected, value));
        match self {
            Self::Boolean(builder) => match value {
                ValueRef::Null => builder.append_null(),
                ValueRef::Integer(i) => builder.append_value(i != 0),
                other => return invalid_value("INTEGER or NULL", other),
            },
            Self::Varchar(builder) => match value {
                ValueRef::Null => builder.append_null(),
                ValueRef::Text(t) => builder.append_value(t),
                // `DATE` and `DATETIME` columns store a text that looks like a number as a number.
                ValueRef::Integer(_) | ValueRef::Real(_) => append_as_string(builder, value),
                other => return invalid_value("TEXT, INTEGER, REAL, or NULL", other),
            },
            Self::Double(builder) => match value {
                ValueRef::Null => builder.append_null(),
                ValueRef::Real(f) => builder.append_value(f),
                // NUMERIC and DECIMAL columns store whole numbers as integers.
                ValueRef::Integer(i) => builder.append_value(i as f64),
                other => return invalid_value("REAL, INTEGER, or NULL", other),
            },
            Self::Integer(builder) => match value {
                ValueRef::Null => builder.append_null(),
                ValueRef::Integer(i) => builder.append_value(i),
                // SQLite keeps a large whole number (e.g., 1e16) as REAL.
                ValueRef::Real(f) => match whole_number(f) {
                    Some(i) => builder.append_value(i),
                    None => return invalid_value("whole number or NULL", value),
                },
                other => return invalid_value("whole number or NULL", other),
            },
            Self::Blob(builder) => match value {
                ValueRef::Null => builder.append_null(),
                ValueRef::Blob(b) => builder.append_value(b),
                ValueRef::Text(t) => builder.append_value(t),
                other => return invalid_value("BLOB, TEXT, or NULL", other),
            },
            Self::Other(builder) => append_as_string(builder, value),
            Self::Geometry(builder) => match value {
                ValueRef::Null => builder.push_wkb(None)?,
                ValueRef::Blob(b) => builder.push_wkb(Some(gpkg_geometry_to_wkb_bytes(b)?))?,
                other => return invalid_value("BLOB or NULL", other),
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
            Self::Geometry(builder) => builder.finish().into_array_ref(),
        }
    }
}

/// The Arrow field of a column. The type must match the array that [`ArrayBuilder::new`] builds.
pub(super) fn column_spec_to_field(spec: &ColumnSpec, wkb_type: Option<&WkbType>) -> Field {
    let data_type = match spec.column_type {
        ColumnType::Boolean => DataType::Boolean,
        ColumnType::Varchar | ColumnType::Date | ColumnType::Datetime | ColumnType::Other => {
            DataType::Utf8
        }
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

/// The integer equal to a floating point number, if there is one.
fn whole_number(f: f64) -> Option<i64> {
    // `i64::MAX` is not a `f64`, but the number after it, 2^63, is.
    const MIN: f64 = i64::MIN as f64;
    (f.fract() == 0.0 && (MIN..-MIN).contains(&f)).then_some(f as i64)
}

fn invalid_value(column: &str, expected: &'static str, value: ValueRef<'_>) -> GpkgError {
    GpkgError::InvalidArrowValue {
        column: column.to_string(),
        expected,
        actual: value.type_name(),
    }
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
    use arrow_array::types::{Float64Type, Int64Type};
    use arrow_array::{ArrayRef, RecordBatch};
    use arrow_schema::ArrowError;

    fn build(column_type: ColumnType, values: &[ValueRef<'_>]) -> Result<ArrayRef> {
        let mut builder = ArrayBuilder::new(column_type, None, values.len());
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
        // SQLite converts 2.0 to an integer by itself, but not 1e16.
        for batch in read_both("INTEGER", "(1), (2.0), (1e16), (NULL)")? {
            assert_eq!(
                batch?["col"]
                    .as_primitive::<Int64Type>()
                    .iter()
                    .collect::<Vec<_>>(),
                [Some(1), Some(2), Some(10_000_000_000_000_000), None]
            );
        }
        for batch in read_both("BOOLEAN", "(0), (1), (2), (-1), (NULL)")? {
            assert_eq!(
                batch?["col"].as_boolean().iter().collect::<Vec<_>>(),
                [Some(false), Some(true), Some(true), Some(true), None]
            );
        }
        for batch in read_both("DATE", "('2024-01-02'), ('2024'), (0.5), (NULL)")? {
            assert_eq!(
                batch?["col"].as_string::<i32>().iter().collect::<Vec<_>>(),
                [Some("2024-01-02"), Some("2024"), Some("0.5"), None]
            );
        }
        for batch in read_both("BLOB", "(x'00FF'), ('text'), (NULL)")? {
            assert_eq!(
                batch?["col"].as_binary::<i32>().iter().collect::<Vec<_>>(),
                [Some(&[0x00, 0xFF][..]), Some(b"text"), None]
            );
        }
        for batch in read_both("NUMERIC", "(1), (2.5), (NULL)")? {
            assert_eq!(
                batch?["col"]
                    .as_primitive::<Float64Type>()
                    .iter()
                    .collect::<Vec<_>>(),
                [Some(1.0), Some(2.5), None]
            );
        }
        Ok(())
    }

    #[test]
    fn readers_reject_values_that_cannot_be_converted() -> Result<()> {
        for (column_type, value, actual_type) in [
            ("INTEGER", "1.5", "REAL"),
            ("INTEGER", "'text'", "TEXT"),
            ("INTEGER", "x'00'", "BLOB"),
            ("BOOLEAN", "0.5", "REAL"),
            ("BOOLEAN", "'true'", "TEXT"),
            ("DOUBLE", "'text'", "TEXT"),
            ("TEXT", "x'00'", "BLOB"),
            ("BLOB", "1", "INTEGER"),
            ("BLOB", "1.5", "REAL"),
        ] {
            for batch in read_both(column_type, &format!("({value})"))? {
                let Err(ArrowError::ExternalError(error)) = batch else {
                    panic!("{value} in {column_type}: {batch:?}");
                };
                match error.downcast_ref::<GpkgError>() {
                    Some(GpkgError::InvalidArrowValue { column, actual, .. }) => {
                        assert_eq!((column.as_str(), *actual), ("col", actual_type));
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
                Err(GpkgError::InvalidArrowValue { actual: "REAL", .. })
            ));
        }
        Ok(())
    }
}
