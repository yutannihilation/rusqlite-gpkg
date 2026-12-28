use std::fmt::Write;

use arrow_array::ArrayRef;
use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Float64Builder, Int64Builder, StringBuilder,
};
use geoarrow_array::{GeoArrowArray, builder::WkbBuilder};

use crate::curve::curve_bounds;
use crate::error::{GpkgError, Result};
use crate::gpkg::{ensure_supported_wkb, gpkg_geometry_to_wkb_bytes};
use crate::{ColumnType, ValueRef};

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
    /// Create a builder for a property column.
    ///
    /// A geometry becomes a plain BLOB, because the CRS is not known here. Use
    /// [`ArrayBuilder::Geometry`] to get WKB.
    pub(super) fn new(column_type: ColumnType, capacity: usize) -> Self {
        let string_builder = || StringBuilder::with_capacity(capacity, 8 * capacity);
        match column_type {
            ColumnType::Boolean => Self::Boolean(BooleanBuilder::with_capacity(capacity)),
            ColumnType::Varchar | ColumnType::Date | ColumnType::Datetime => {
                Self::Varchar(string_builder())
            }
            ColumnType::Other => Self::Other(string_builder()),
            ColumnType::Double => Self::Double(Float64Builder::with_capacity(capacity)),
            ColumnType::Integer => Self::Integer(Int64Builder::with_capacity(capacity)),
            ColumnType::Blob | ColumnType::Geometry => {
                Self::Blob(BinaryBuilder::with_capacity(capacity, 8 * capacity))
            }
        }
    }

    #[inline]
    pub(super) fn push(&mut self, value: ValueRef<'_>) -> Result<()> {
        match self {
            Self::Boolean(builder) => match value {
                ValueRef::Null => builder.append_null(),
                ValueRef::Integer(i) => builder.append_value(i == 1),
                other => return Err(invalid_value("INTEGER or NULL", other)),
            },
            Self::Varchar(builder) => match value {
                ValueRef::Null => builder.append_null(),
                ValueRef::Text(t) => builder.append_value(t),
                other => return Err(invalid_value("TEXT or NULL", other)),
            },
            Self::Double(builder) => match value {
                ValueRef::Null => builder.append_null(),
                ValueRef::Real(f) => builder.append_value(f),
                // NUMERIC and DECIMAL columns store whole numbers as integers.
                ValueRef::Integer(i) => builder.append_value(i as f64),
                other => return Err(invalid_value("REAL, INTEGER, or NULL", other)),
            },
            Self::Integer(builder) => match value {
                ValueRef::Null => builder.append_null(),
                ValueRef::Integer(i) => builder.append_value(i),
                other => return Err(invalid_value("INTEGER or NULL", other)),
            },
            Self::Blob(builder) => match value {
                ValueRef::Null => builder.append_null(),
                ValueRef::Blob(b) => builder.append_value(b),
                other => return Err(invalid_value("BLOB or NULL", other)),
            },
            Self::Other(builder) => append_as_string(builder, value),
            Self::Geometry(builder) => match value {
                ValueRef::Null => builder.push_wkb(None)?,
                ValueRef::Blob(b) => push_wkb(builder, gpkg_geometry_to_wkb_bytes(b)?)?,
                other => return Err(invalid_value("BLOB or NULL", other)),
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

fn invalid_value(expected: &'static str, value: ValueRef<'_>) -> GpkgError {
    GpkgError::InvalidArrowValue {
        expected,
        actual: value.type_name(),
    }
}

/// Append a value of a `ColumnType::Other` column, which can be of any type, as
/// a string. A BLOB is in hexadecimal, as `hex()` of SQLite returns it.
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

/// Add WKB as it is, also if it is a curve.
fn push_wkb(builder: &mut WkbBuilder<i32>, wkb: &[u8]) -> Result<()> {
    match ensure_supported_wkb(wkb) {
        Ok(()) => builder.push_wkb(Some(wkb))?,
        Err(GpkgError::UnsupportedGeometryType(_)) => {
            // `push_wkb()` cannot parse curves, so check that the WKB is valid here.
            curve_bounds(wkb)?;
            // SAFETY: the WKB is valid.
            unsafe { builder.push_wkb_unchecked(Some(wkb)) };
        }
        Err(err) => return Err(err),
    }
    Ok(())
}
