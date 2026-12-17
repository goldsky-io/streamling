use crate::streamling_err;
use datafusion::error::Result;

const SECONDS_PER_DAY: i64 = 86_400;
/// Days from 1970-01-01 to 4714-11-24 BC (Julian day 0), the first day of
/// PostgreSQL's `timestamp` and `date` ranges.
const MIN_DAYS: i64 = -2_440_588;
/// Days from 1970-01-01 to 294277-01-01, the first day past PostgreSQL's
/// `timestamp` range.
const TIMESTAMP_END_DAYS: i64 = 106_762_940;
/// Days from 1970-01-01 to 5874898-01-01, the first day past PostgreSQL's
/// `date` range.
const DATE_END_DAYS: i64 = 2_145_042_906;

/// Format Unix epoch seconds as PostgreSQL `timestamp` text
/// (`YYYY-MM-DD HH:MM:SS[.ffffff][ BC]`). Nanoseconds are truncated to
/// microseconds.
pub fn format_timestamp(seconds: i64, nanos: u32) -> Result<String> {
    let days = seconds.div_euclid(SECONDS_PER_DAY);
    if !(MIN_DAYS..TIMESTAMP_END_DAYS).contains(&days) {
        return Err(streamling_err!(
            "timestamp {seconds} s since 1970-01-01 is outside the PostgreSQL timestamp range 4714-11-24 BC..294276-12-31"
        )
        .into());
    }
    let date = format_civil_date(days);
    let seconds_in_day = seconds.rem_euclid(SECONDS_PER_DAY);
    let (hours, minutes, secs) = (
        seconds_in_day / 3_600,
        seconds_in_day % 3_600 / 60,
        seconds_in_day % 60,
    );
    let micros = nanos / 1_000;
    let fraction = if micros > 0 {
        format!(".{micros:06}")
    } else {
        String::new()
    };
    Ok(format!(
        "{}-{:02}-{:02} {hours:02}:{minutes:02}:{secs:02}{fraction}{}",
        date.year, date.month, date.day, date.era
    ))
}

/// Format an Arrow timestamp value (`unit`s since the Unix epoch, UTC) as
/// PostgreSQL `timestamp` text. The zone of the Arrow type is ignored: the
/// value is already UTC, and a `timestamp` column drops an offset.
pub fn format_timestamp_value(value: i64, unit: arrow_schema::TimeUnit) -> Result<String> {
    use arrow_schema::TimeUnit;
    let per_second: i64 = match unit {
        TimeUnit::Second => 1,
        TimeUnit::Millisecond => 1_000,
        TimeUnit::Microsecond => 1_000_000,
        TimeUnit::Nanosecond => 1_000_000_000,
    };
    let nanos = value.rem_euclid(per_second) * (1_000_000_000 / per_second);
    format_timestamp(value.div_euclid(per_second), nanos as u32)
}

/// Format days since Unix epoch as PostgreSQL `date` text (`YYYY-MM-DD[ BC]`).
pub fn format_date_from_days(days: i64) -> Result<String> {
    if !(MIN_DAYS..DATE_END_DAYS).contains(&days) {
        return Err(streamling_err!(
            "date {days} days since 1970-01-01 is outside the PostgreSQL date range 4714-11-24 BC..5874897-12-31"
        )
        .into());
    }
    let date = format_civil_date(days);
    Ok(format!(
        "{}-{:02}-{:02}{}",
        date.year, date.month, date.day, date.era
    ))
}

struct CivilDate {
    /// Zero-padded year as PostgreSQL writes it: always positive, with
    /// astronomical year 0 as 1 BC.
    year: String,
    month: i64,
    day: i64,
    /// `" BC"` for astronomical years <= 0, else empty.
    era: &'static str,
}

fn format_civil_date(days: i64) -> CivilDate {
    let (year, month, day) = civil_from_days(days);
    let (year, era) = if year <= 0 {
        (1 - year, " BC")
    } else {
        (year, "")
    };
    CivilDate {
        year: format!("{year:04}"),
        month,
        day,
        era,
    }
}

/// Proleptic Gregorian date for days since 1970-01-01, from Howard Hinnant's
/// `civil_from_days` (<https://howardhinnant.github.io/date_algorithms.html>).
/// Callers bound `days`, so the arithmetic cannot overflow.
fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let day_of_era = z.rem_euclid(146_097);
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let mp = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_format_timestamp_epoch() {
        assert_eq!(format_timestamp(0, 0).unwrap(), "1970-01-01 00:00:00");
    }

    #[test]
    fn test_format_timestamp_with_seconds() {
        assert_eq!(format_timestamp(1000, 0).unwrap(), "1970-01-01 00:16:40");
    }

    #[test]
    fn test_format_timestamp_with_fractional() {
        assert_eq!(
            format_timestamp(1736067304, 123456789).unwrap(),
            "2025-01-05 08:55:04.123456"
        );
    }

    #[test]
    fn test_format_date_from_days() {
        assert_eq!(format_date_from_days(0).unwrap(), "1970-01-01");
        assert_eq!(format_date_from_days(1).unwrap(), "1970-01-02");
        assert_eq!(format_date_from_days(MIN_DAYS).unwrap(), "4714-11-24 BC");
        assert_eq!(
            format_date_from_days(DATE_END_DAYS - 1).unwrap(),
            "5874897-12-31"
        );
        assert!(format_date_from_days(MIN_DAYS - 1).is_err());
        assert!(format_date_from_days(DATE_END_DAYS).is_err());
        assert!(format_date_from_days(i64::MIN).is_err());
        assert!(format_date_from_days(i64::MAX).is_err());
    }

    #[test]
    fn test_format_timestamp_range_edges() {
        let first = MIN_DAYS * SECONDS_PER_DAY;
        let end = TIMESTAMP_END_DAYS * SECONDS_PER_DAY;
        assert_eq!(
            format_timestamp(first, 0).unwrap(),
            "4714-11-24 00:00:00 BC"
        );
        assert_eq!(
            format_timestamp(end - 1, 999_999_999).unwrap(),
            "294276-12-31 23:59:59.999999"
        );
        assert!(format_timestamp(first - 1, 0).is_err());
        assert!(format_timestamp(end, 0).is_err());
        assert!(format_timestamp(i64::MIN, 0).is_err());
        assert!(format_timestamp(i64::MAX, 0).is_err());
    }

    /// PostgreSQL writes astronomical year 0 as 1 BC, -1 as 2 BC, and so on,
    /// down to 4714-11-24 BC (Julian day 0).
    #[test]
    fn test_bc_years() {
        const DAY_0001_01_01: i64 = -719_162;
        const DAY_4714_11_24_BC: i64 = -2_440_588;
        assert_eq!(format_date_from_days(DAY_0001_01_01).unwrap(), "0001-01-01");
        assert_eq!(
            format_date_from_days(DAY_0001_01_01 - 1).unwrap(),
            "0001-12-31 BC"
        );
        assert_eq!(format_date_from_days(-719_528).unwrap(), "0001-01-01 BC");
        assert_eq!(format_date_from_days(-719_529).unwrap(), "0002-12-31 BC");
        assert_eq!(format_date_from_days(-2_440_550).unwrap(), "4713-01-01 BC");
        assert_eq!(
            format_date_from_days(DAY_4714_11_24_BC).unwrap(),
            "4714-11-24 BC"
        );
        assert!(format_date_from_days(DAY_4714_11_24_BC - 1).is_err());

        let year_1 = DAY_0001_01_01 * SECONDS_PER_DAY;
        assert_eq!(
            format_timestamp(year_1 - 1, 500_000_000).unwrap(),
            "0001-12-31 23:59:59.500000 BC"
        );
        assert_eq!(
            format_timestamp(-719_528 * SECONDS_PER_DAY, 0).unwrap(),
            "0001-01-01 00:00:00 BC"
        );
        assert_eq!(
            format_timestamp(-2_440_550 * SECONDS_PER_DAY, 0).unwrap(),
            "4713-01-01 00:00:00 BC"
        );
        let first = DAY_4714_11_24_BC * SECONDS_PER_DAY;
        assert_eq!(
            format_timestamp(first, 0).unwrap(),
            "4714-11-24 00:00:00 BC"
        );
        assert!(format_timestamp(first - 1, 999_999_999).is_err());
    }

    /// The closed-form calculation must write exactly what the previous
    /// day-by-day loop wrote for every value from year 1 on. The previous
    /// loop wrote year 0 and earlier as `0000` and `-001`.
    #[test]
    fn test_matches_previous_formatter_in_range() {
        let first = -719_162 * SECONDS_PER_DAY;
        let end = TIMESTAMP_END_DAYS * SECONDS_PER_DAY;
        let mut samples: Vec<i64> = vec![first, -1, 0, 1, end - 1];
        // Every day of 1896..2104: leap and non-leap years, 1900, 2000, 2100.
        samples.extend((-27_028..48_942).map(|d| d * SECONDS_PER_DAY + 45_296));
        // A spread across the whole range, off any day or year boundary. The
        // previous loop walks month by month, so keep this sample small.
        let step = (end - first) / 101;
        samples.extend((0..101).map(|i| first + i * step + 3_723));
        for seconds in samples {
            for nanos in [0, 999, 1_000, 999_999_999] {
                assert_eq!(
                    format_timestamp(seconds, nanos).unwrap(),
                    previous_format_timestamp(seconds, nanos),
                    "seconds={seconds} nanos={nanos}"
                );
            }
        }
    }

    fn previous_format_timestamp(seconds: i64, nanos: u32) -> String {
        const SECONDS_PER_DAY: i64 = 86400;
        const SECONDS_PER_HOUR: i64 = 3600;
        const SECONDS_PER_MINUTE: i64 = 60;

        // Handle negative timestamps by adjusting days and seconds_in_day
        let (days, seconds_in_day) = if seconds >= 0 {
            (seconds / SECONDS_PER_DAY, seconds % SECONDS_PER_DAY)
        } else {
            // For negative: round down days, adjust seconds_in_day to be positive
            let days = (seconds - SECONDS_PER_DAY + 1) / SECONDS_PER_DAY;
            let rem = seconds % SECONDS_PER_DAY;
            let seconds_in_day = if rem < 0 { rem + SECONDS_PER_DAY } else { rem };
            (days, seconds_in_day)
        };

        // Calculate date starting from 1970-01-01
        let mut year = 1970i64;
        let mut month = 1u32;
        let mut day = 1u32;
        let mut remaining_days = days;

        // Handle negative days (before 1970)
        while remaining_days < 0 {
            year -= 1;
            let days_in_year = if is_leap_year(year) { 366 } else { 365 };
            remaining_days += days_in_year;
        }

        // Add days to get to the correct date
        while remaining_days > 0 {
            let days_in_month = days_in_month(year, month) as i64;
            if remaining_days >= days_in_month {
                remaining_days -= days_in_month;
                month += 1;
                if month > 12 {
                    month = 1;
                    year += 1;
                }
            } else {
                day += remaining_days as u32;
                remaining_days = 0;
            }
        }

        // Handle day overflow (shouldn't happen with correct logic, but safety check)
        while day > days_in_month(year, month) {
            day -= days_in_month(year, month);
            month += 1;
            if month > 12 {
                month = 1;
                year += 1;
            }
        }

        // Calculate time components
        let hours = (seconds_in_day / SECONDS_PER_HOUR) as u32;
        let minutes = ((seconds_in_day % SECONDS_PER_HOUR) / SECONDS_PER_MINUTE) as u32;
        let secs = (seconds_in_day % SECONDS_PER_MINUTE) as u32;

        // Format fractional seconds (microseconds)
        let micros = nanos / 1000;

        if micros > 0 {
            format!(
                "{:04}-{:02}-{:02} {:02}:{:02}:{:02}.{:06}",
                year, month, day, hours, minutes, secs, micros
            )
        } else {
            format!(
                "{:04}-{:02}-{:02} {:02}:{:02}:{:02}",
                year, month, day, hours, minutes, secs
            )
        }
    }

    /// Check if a year is a leap year
    fn is_leap_year(year: i64) -> bool {
        (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0)
    }

    /// Get number of days in a month
    fn days_in_month(year: i64, month: u32) -> u32 {
        match month {
            1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
            4 | 6 | 9 | 11 => 30,
            2 => {
                if is_leap_year(year) {
                    29
                } else {
                    28
                }
            }
            _ => 0,
        }
    }
}
