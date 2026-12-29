//! Conversions between the values of `DATE` and `DATETIME` columns, which are ISO 8601 texts, and
//! those of `Date32` and `Timestamp` arrays, which are counts since the Unix epoch.
//!
//! These use the civil types of jiff instead of [`jiff::Timestamp`], because its range ends at
//! `9999-12-30T22:00:00Z`, while `9999-12-31T23:59:59Z` is commonly used as "no end".

use std::fmt::Write;

use arrow_array::builder::StringBuilder;
use arrow_array::cast::AsArray;
use arrow_array::temporal_conversions::SECONDS_IN_DAY;
use arrow_array::types::{
    ArrowPrimitiveType, ArrowTimestampType, Date32Type, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType,
};
use arrow_array::{Array, PrimitiveArray, StringArray};
use arrow_schema::{DataType, TimeUnit};
use jiff::SignedDuration;
use jiff::civil::{DateTime, Time, date};
use jiff::fmt::temporal::Pieces;

use crate::error::{GpkgError, Result};

const UNIX_EPOCH: DateTime = date(1970, 1, 1).at(0, 0, 0, 0);

/// The type to read a `DATETIME` column as.
///
/// The format of GeoPackage has milliseconds, but the files of other tools can have more digits (e.g.,
/// Python writes microseconds). Nanoseconds would limit the years to 1677-2262.
pub(super) fn timestamp_data_type() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
}

/// The date-time as it is written in a text, without applying the offset. A date is at midnight.
fn local_datetime(pieces: &Pieces<'_>) -> DateTime {
    let time = pieces.time().unwrap_or(Time::MIN);
    pieces.date().to_datetime(time)
}

/// Parse the text of a `DATE` column into the value of a `Date32` array. This returns `None` if the
/// text is not a date, or has a time other than midnight, which would be lost.
///
/// The date is the one in the text. Converting it to UTC could make it the day before or after.
pub(super) fn parse_date32(text: &str) -> Option<i32> {
    let local = local_datetime(&Pieces::parse(text).ok()?);
    if local.time() != Time::MIN {
        return None;
    }
    i32::try_from(local.duration_since(UNIX_EPOCH).as_secs() / SECONDS_IN_DAY).ok()
}

/// Parse the text of a `DATETIME` column into the value of an array of [`timestamp_data_type()`].
/// This returns `None` if the text is not a date-time, or is more precise than a microsecond.
///
/// A text without an offset is in UTC, as in SQLite.
pub(super) fn parse_timestamp(text: &str) -> Option<i64> {
    let pieces = Pieces::parse(text).ok()?;
    let offset = match pieces.to_numeric_offset() {
        Some(offset) => offset.seconds(),
        // The time is not in UTC, but in the time zone of this name.
        None if pieces.time_zone_annotation().is_some() => return None,
        None => 0,
    };
    let duration = local_datetime(&pieces).duration_since(UNIX_EPOCH)
        - SignedDuration::from_secs(offset.into());
    if duration.subsec_nanos() % 1_000 != 0 {
        return None;
    }
    i64::try_from(duration.as_micros()).ok()
}

/// Convert the time since the Unix epoch into a date-time whose year has four digits, the only ones
/// that the formats of GeoPackage allow.
fn to_datetime(duration: SignedDuration) -> std::result::Result<DateTime, &'static str> {
    UNIX_EPOCH
        .checked_add(duration)
        .ok()
        .filter(|datetime| (0..=9999).contains(&datetime.year()))
        .ok_or("the year is not between 0 and 9999")
}

/// Convert a `Date32` or `Timestamp` array into the texts to store in a `DATE` (`YYYY-MM-DD`) or
/// `DATETIME` (`YYYY-MM-DDTHH:MM:SS.SSSZ`) column. `column` is the name of the column, for the error.
pub(super) fn to_text(column: &str, array: &dyn Array) -> Result<StringArray> {
    let text = match array.data_type() {
        DataType::Date32 => date32_to_text(array.as_primitive()),
        DataType::Timestamp(unit, _) => match unit {
            TimeUnit::Second => {
                timestamp_to_text::<TimestampSecondType>(array, SignedDuration::from_secs)
            }
            TimeUnit::Millisecond => {
                timestamp_to_text::<TimestampMillisecondType>(array, SignedDuration::from_millis)
            }
            TimeUnit::Microsecond => {
                timestamp_to_text::<TimestampMicrosecondType>(array, SignedDuration::from_micros)
            }
            TimeUnit::Nanosecond => {
                timestamp_to_text::<TimestampNanosecondType>(array, SignedDuration::from_nanos)
            }
        },
        other => unreachable!("neither a date nor a timestamp: {other}"),
    };
    text.map_err(|reason| GpkgError::UnsupportedArrowValue {
        column: column.to_string(),
        reason,
    })
}

fn date32_to_text(
    array: &PrimitiveArray<Date32Type>,
) -> std::result::Result<StringArray, &'static str> {
    build_text(array, "YYYY-MM-DD".len(), |days, text| {
        let datetime = to_datetime(SignedDuration::from_secs(i64::from(days) * SECONDS_IN_DAY))?;
        write!(text, "{}", datetime.date()).expect(INFALLIBLE);
        Ok(())
    })
}

/// The value is an instant in UTC, whatever the time zone of the array is. If it has no time zone,
/// it is a local time in an unknown one, which this regards as UTC.
///
/// The format of GeoPackage has 3 digits of fractional seconds. A value with microseconds gets 6, so
/// that it is not lost, and that whatever the readers return can be written.
fn timestamp_to_text<T: ArrowTimestampType>(
    array: &dyn Array,
    to_duration: fn(i64) -> SignedDuration,
) -> std::result::Result<StringArray, &'static str> {
    let array = array.as_primitive::<T>();
    build_text(array, "YYYY-MM-DDTHH:MM:SS.SSSZ".len(), |value, text| {
        let duration = to_duration(value);
        let nanos = duration.subsec_nanos();
        if nanos % 1_000 != 0 {
            return Err("it is more precise than a microsecond; cast the column to microseconds");
        }
        let digits = if nanos % 1_000_000 == 0 { 3 } else { 6 };
        write!(text, "{:.digits$}Z", to_datetime(duration)?).expect(INFALLIBLE);
        Ok(())
    })
}

const INFALLIBLE: &str = "writing to a StringBuilder never fails";

/// Build an array of texts of about the length `text_len`, which `write_value` writes.
fn build_text<T: ArrowPrimitiveType>(
    array: &PrimitiveArray<T>,
    text_len: usize,
    write_value: impl Fn(T::Native, &mut StringBuilder) -> std::result::Result<(), &'static str>,
) -> std::result::Result<StringArray, &'static str> {
    let mut builder = StringBuilder::with_capacity(array.len(), text_len * array.len());
    for value in array {
        match value {
            Some(value) => {
                write_value(value, &mut builder)?;
                // This ends the value written above.
                builder.append_value("");
            }
            None => builder.append_null(),
        }
    }
    Ok(builder.finish())
}

#[cfg(test)]
mod tests {
    use super::{parse_date32, parse_timestamp, to_text};
    use crate::GpkgError;
    use arrow_array::types::ArrowTimestampType;
    use arrow_array::{
        Date32Array, PrimitiveArray, StringArray, TimestampMicrosecondArray,
        TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray,
    };

    // 2024-01-15T10:30:00Z
    const SECONDS: i64 = 1_705_314_600;
    const MICROS: i64 = SECONDS * 1_000_000;

    #[test]
    fn parses_dates() {
        for (text, expected) in [
            ("1970-01-01", Some(0)),
            ("1969-12-31", Some(-1)),
            ("2024-01-15", Some(19_737)),
            ("0000-01-01", Some(-719_528)),
            ("9999-12-31", Some(2_932_896)),
            // Nothing is lost if the time is midnight.
            ("2024-01-15T00:00:00.000Z", Some(19_737)),
            ("2024-01-15T10:30:00Z", None),
            ("2024-01-15T00:00:00.000000001Z", None),
            // The date is the one in the text, not in UTC.
            ("2024-01-15T00:00:00+09:00", Some(19_737)),
            ("2024-01-15T00:00:00-04:00", Some(19_737)),
            ("2024-01-15T20:00:00-04:00", None),
            ("2024-02-30", None),
            ("2024/01/15", None),
            ("", None),
        ] {
            assert_eq!(parse_date32(text), expected, "{text:?}");
        }
    }

    #[test]
    fn parses_datetimes() {
        for (text, expected) in [
            ("1970-01-01T00:00:00.000Z", Some(0)),
            ("1969-12-31T23:59:59.999Z", Some(-1_000)),
            ("2024-01-15T10:30:00.000Z", Some(MICROS)),
            ("2024-01-15T10:30:00Z", Some(MICROS)),
            ("2024-01-15T10:30Z", Some(MICROS)),
            ("2024-01-15T10:30:00.123456Z", Some(MICROS + 123_456)),
            ("2024-01-15T10:30:00.1234567Z", None),
            ("2024-01-15T19:30:00+09:00", Some(MICROS)),
            ("2024-01-15T05:00:00.000-05:30", Some(MICROS)),
            // `CURRENT_TIMESTAMP` of SQLite is in this format, in UTC.
            ("2024-01-15 10:30:00", Some(MICROS)),
            ("2024-01-15", Some(19_737 * 86_400 * 1_000_000)),
            ("9999-12-31T23:59:59.999Z", Some(253_402_300_799_999_000)),
            ("2024-01-15T10:30:00[Asia/Tokyo]", None),
            ("10:30:00", None),
            ("text", None),
        ] {
            assert_eq!(parse_timestamp(text), expected, "{text:?}");
        }
    }

    fn assert_unsupported(result: crate::Result<StringArray>, expected_reason: &str) {
        match result {
            Err(GpkgError::UnsupportedArrowValue { column, reason }) => {
                assert_eq!(column, "col");
                assert!(reason.contains(expected_reason), "{reason}");
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn formats_dates() -> crate::Result<()> {
        let array = Date32Array::from(vec![Some(19_737), None, Some(-719_528), Some(2_932_896)]);
        assert_eq!(
            to_text("col", &array)?,
            StringArray::from(vec![
                Some("2024-01-15"),
                None,
                Some("0000-01-01"),
                Some("9999-12-31")
            ])
        );
        for days in [-719_529, 2_932_897, i32::MIN, i32::MAX] {
            assert_unsupported(to_text("col", &Date32Array::from(vec![days])), "year");
        }
        Ok(())
    }

    #[test]
    fn formats_timestamps_of_all_units() -> crate::Result<()> {
        fn check<T: ArrowTimestampType>(
            array: PrimitiveArray<T>,
            expected: &str,
        ) -> crate::Result<()> {
            for array in [
                array.clone(),
                array.clone().with_timezone("UTC"),
                // The value is in UTC even if the array has another time zone.
                array.with_timezone("+09:00"),
            ] {
                let expected = StringArray::from(vec![Some(expected), None]);
                assert_eq!(to_text("col", &array)?, expected);
            }
            Ok(())
        }

        check(
            TimestampSecondArray::from(vec![Some(SECONDS), None]),
            "2024-01-15T10:30:00.000Z",
        )?;
        check(
            TimestampMillisecondArray::from(vec![Some(-1), None]),
            "1969-12-31T23:59:59.999Z",
        )?;
        check(
            TimestampMicrosecondArray::from(vec![Some(MICROS + 120_000), None]),
            "2024-01-15T10:30:00.120Z",
        )?;
        // Microseconds are kept, although the format of GeoPackage has only milliseconds.
        check(
            TimestampMicrosecondArray::from(vec![Some(MICROS + 120_001), None]),
            "2024-01-15T10:30:00.120001Z",
        )?;
        check(
            TimestampNanosecondArray::from(vec![Some(-1_000), None]),
            "1969-12-31T23:59:59.999999Z",
        )?;
        check(
            TimestampNanosecondArray::from(vec![Some(MICROS * 1_000), None]),
            "2024-01-15T10:30:00.000Z",
        )
    }

    #[test]
    fn rejects_timestamps_that_datetime_cannot_represent() {
        assert_unsupported(
            to_text("col", &TimestampNanosecondArray::from(vec![-1])),
            "microsecond",
        );
        for seconds in [-62_167_219_201, 253_402_300_800, i64::MIN, i64::MAX] {
            assert_unsupported(
                to_text("col", &TimestampSecondArray::from(vec![seconds])),
                "year",
            );
        }
    }
}
