//! Conversions between the values of `DATE` and `DATETIME` columns, which are ISO 8601 texts, and
//! those of `Date32` and `Timestamp` arrays, which are counts since the Unix epoch.
//!
//! These use the civil types of jiff instead of [`jiff::Timestamp`], because its range ends at
//! `9999-12-30T22:00:00Z`, while `9999-12-31T23:59:59Z` is commonly used as "no end".

use arrow_array::types::{ArrowPrimitiveType, ArrowTimestampType, Date32Type};
use arrow_array::{PrimitiveArray, StringArray};
use arrow_schema::{DataType, TimeUnit};
use jiff::SignedDuration;
use jiff::civil::{DateTime, Time, date};
use jiff::fmt::temporal::Pieces;

use crate::error::{GpkgError, Result};

const UNIX_EPOCH: DateTime = date(1970, 1, 1).at(0, 0, 0, 0);
const SECONDS_PER_DAY: i64 = 86_400;

/// The time zone of the timestamps that the readers return.
pub(super) const UTC: &str = "UTC";

/// The type to read a `DATETIME` column as.
///
/// GeoPackage has only milliseconds, but the files of other tools can have more digits (e.g.,
/// Python writes microseconds). Nanoseconds would limit the years to 1677-2262.
pub(super) fn timestamp_data_type() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, Some(UTC.into()))
}

/// Parse a text into the time since the Unix epoch. A text without an offset is in UTC, as in
/// SQLite, and one without a time is at midnight.
fn parse(text: &str) -> Option<SignedDuration> {
    let pieces = Pieces::parse(text).ok()?;
    let offset = match pieces.to_numeric_offset() {
        Some(offset) => offset.seconds(),
        // The time is not in UTC, but in the time zone of this name.
        None if pieces.time_zone_annotation().is_some() => return None,
        None => 0,
    };
    let local = pieces
        .date()
        .to_datetime(pieces.time().unwrap_or(Time::MIN));
    Some(local.duration_since(UNIX_EPOCH) - SignedDuration::from_secs(offset.into()))
}

/// Parse the text of a `DATE` column into the value of a `Date32` array. This returns `None` if the
/// text is not a date, or has a time other than midnight, which would be lost.
pub(super) fn parse_date32(text: &str) -> Option<i32> {
    let duration = parse(text)?;
    if duration.subsec_nanos() != 0 || duration.as_secs() % SECONDS_PER_DAY != 0 {
        return None;
    }
    i32::try_from(duration.as_secs() / SECONDS_PER_DAY).ok()
}

/// Parse the text of a `DATETIME` column into the value of an array of [`timestamp_data_type()`].
/// This returns `None` if the text is not a date-time, or is more precise than a microsecond.
pub(super) fn parse_timestamp(text: &str) -> Option<i64> {
    let duration = parse(text)?;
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

/// Convert an array into the texts to store in a `DATE` column (`YYYY-MM-DD`). `column` is the name
/// of the column, for the error.
pub(super) fn date32_to_text(
    column: &str,
    array: &PrimitiveArray<Date32Type>,
) -> Result<StringArray> {
    to_text(column, array, |days| {
        let duration = SignedDuration::from_secs(i64::from(days) * SECONDS_PER_DAY);
        Ok(to_datetime(duration)?.date().to_string())
    })
}

/// Convert an array into the texts to store in a `DATETIME` column (`YYYY-MM-DDTHH:MM:SS.SSSZ`).
///
/// The value is an instant in UTC, whatever the time zone of the array is. If it has no time zone,
/// it is a local time in an unknown one, which this regards as UTC.
pub(super) fn timestamp_to_text<T: ArrowTimestampType>(
    column: &str,
    array: &PrimitiveArray<T>,
) -> Result<StringArray> {
    to_text(column, array, |value| {
        let duration = match T::UNIT {
            TimeUnit::Second => SignedDuration::from_secs(value),
            TimeUnit::Millisecond => SignedDuration::from_millis(value),
            TimeUnit::Microsecond => SignedDuration::from_micros(value),
            TimeUnit::Nanosecond => SignedDuration::from_nanos(value),
        };
        if duration.subsec_nanos() % 1_000_000 != 0 {
            return Err("it is more precise than a millisecond; cast the column to milliseconds");
        }
        Ok(format!("{:.3}Z", to_datetime(duration)?))
    })
}

fn to_text<T: ArrowPrimitiveType>(
    column: &str,
    array: &PrimitiveArray<T>,
    value_to_text: impl Fn(T::Native) -> std::result::Result<String, &'static str>,
) -> Result<StringArray> {
    array
        .iter()
        .map(|value| value.map(&value_to_text).transpose())
        .collect::<std::result::Result<_, _>>()
        .map_err(|reason| GpkgError::UnsupportedArrowValue {
            column: column.to_string(),
            reason,
        })
}

#[cfg(test)]
mod tests {
    use super::{date32_to_text, parse_date32, parse_timestamp, timestamp_to_text};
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
            date32_to_text("col", &array)?,
            StringArray::from(vec![
                Some("2024-01-15"),
                None,
                Some("0000-01-01"),
                Some("9999-12-31")
            ])
        );
        for days in [-719_529, 2_932_897, i32::MIN, i32::MAX] {
            assert_unsupported(
                date32_to_text("col", &Date32Array::from(vec![days])),
                "year",
            );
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
                assert_eq!(timestamp_to_text("col", &array)?, expected);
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
        check(
            TimestampNanosecondArray::from(vec![Some(MICROS * 1_000), None]),
            "2024-01-15T10:30:00.000Z",
        )
    }

    #[test]
    fn rejects_timestamps_that_datetime_cannot_represent() {
        assert_unsupported(
            timestamp_to_text("col", &TimestampMicrosecondArray::from(vec![MICROS + 1])),
            "millisecond",
        );
        assert_unsupported(
            timestamp_to_text("col", &TimestampNanosecondArray::from(vec![-1])),
            "millisecond",
        );
        for seconds in [-62_167_219_201, 253_402_300_800, i64::MIN, i64::MAX] {
            assert_unsupported(
                timestamp_to_text("col", &TimestampSecondArray::from(vec![seconds])),
                "year",
            );
        }
    }
}
