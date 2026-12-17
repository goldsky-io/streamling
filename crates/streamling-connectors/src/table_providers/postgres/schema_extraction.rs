use datafusion::arrow::array::*;
use datafusion::arrow::datatypes::DataType;
use datafusion::error::Result;
use std::sync::Arc;
use streamling_core::streamling_err;

use crate::table_providers::util::timestamp_format;

/// Simple hex encoding for binary data (for PostgreSQL BYTEA)
fn hex_encode(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{:02x}", b)).collect()
}

/// Extract a value from an Arrow array at the given index
/// Returns None for null values, Some(String) for non-null values
pub fn extract_value_from_array(array: &Arc<dyn Array>, index: usize) -> Result<Option<String>> {
    if array.is_null(index) {
        return Ok(None);
    }

    let value = match array.data_type() {
        DataType::Boolean => {
            let arr = array.as_any().downcast_ref::<BooleanArray>().unwrap();
            arr.value(index).to_string()
        }
        DataType::Int8 => {
            let arr = array.as_any().downcast_ref::<Int8Array>().unwrap();
            arr.value(index).to_string()
        }
        DataType::Int16 => {
            let arr = array.as_any().downcast_ref::<Int16Array>().unwrap();
            arr.value(index).to_string()
        }
        DataType::Int32 => {
            let arr = array.as_any().downcast_ref::<Int32Array>().unwrap();
            arr.value(index).to_string()
        }
        DataType::Int64 => {
            let arr = array.as_any().downcast_ref::<Int64Array>().unwrap();
            arr.value(index).to_string()
        }
        DataType::UInt8 => {
            let arr = array.as_any().downcast_ref::<UInt8Array>().unwrap();
            arr.value(index).to_string()
        }
        DataType::UInt16 => {
            let arr = array.as_any().downcast_ref::<UInt16Array>().unwrap();
            arr.value(index).to_string()
        }
        DataType::UInt32 => {
            let arr = array.as_any().downcast_ref::<UInt32Array>().unwrap();
            arr.value(index).to_string()
        }
        DataType::UInt64 => {
            let arr = array.as_any().downcast_ref::<UInt64Array>().unwrap();
            arr.value(index).to_string()
        }
        DataType::Float32 => {
            let arr = array.as_any().downcast_ref::<Float32Array>().unwrap();
            let val = arr.value(index);
            if val.is_finite() {
                val.to_string()
            } else if val.is_nan() {
                "NaN".to_string()
            } else if val.is_infinite() && val.is_sign_positive() {
                "Infinity".to_string()
            } else {
                "-Infinity".to_string()
            }
        }
        DataType::Float64 => {
            let arr = array.as_any().downcast_ref::<Float64Array>().unwrap();
            let val = arr.value(index);
            if val.is_finite() {
                val.to_string()
            } else if val.is_nan() {
                "NaN".to_string()
            } else if val.is_infinite() && val.is_sign_positive() {
                "Infinity".to_string()
            } else {
                "-Infinity".to_string()
            }
        }
        DataType::Utf8 => {
            let arr = array.as_any().downcast_ref::<StringArray>().unwrap();
            arr.value(index).to_string()
        }
        DataType::Utf8View => {
            let arr = array.as_any().downcast_ref::<StringViewArray>().unwrap();
            arr.value(index).to_string()
        }
        DataType::LargeUtf8 => {
            let arr = array.as_any().downcast_ref::<LargeStringArray>().unwrap();
            arr.value(index).to_string()
        }
        DataType::Binary => {
            let arr = array.as_any().downcast_ref::<BinaryArray>().unwrap();
            // Convert binary to hex string for PostgreSQL BYTEA
            format!("\\x{}", hex_encode(arr.value(index)))
        }
        DataType::LargeBinary => {
            let arr = array.as_any().downcast_ref::<LargeBinaryArray>().unwrap();
            format!("\\x{}", hex_encode(arr.value(index)))
        }
        DataType::FixedSizeBinary(_) => {
            let arr = array
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .unwrap();
            format!("\\x{}", hex_encode(arr.value(index)))
        }
        DataType::Date32 => {
            let arr = array.as_any().downcast_ref::<Date32Array>().unwrap();
            // Date32 represents days since Unix epoch (1970-01-01)
            timestamp_format::format_date_from_days(arr.value(index).into())?
        }
        DataType::Date64 => {
            let arr = array.as_any().downcast_ref::<Date64Array>().unwrap();
            // Date64 represents milliseconds since Unix epoch
            timestamp_format::format_date_from_days(arr.value(index).div_euclid(86_400_000))?
        }
        DataType::Timestamp(unit, _tz) => {
            // Convert Arrow timestamp to PostgreSQL timestamp string format
            // Arrow timestamps are stored as integers representing time since Unix epoch
            let (timestamp_seconds, nanos) = match unit {
                datafusion::arrow::datatypes::TimeUnit::Second => {
                    let arr = array
                        .as_any()
                        .downcast_ref::<TimestampSecondArray>()
                        .unwrap();
                    (arr.value(index), 0)
                }
                datafusion::arrow::datatypes::TimeUnit::Millisecond => {
                    let arr = array
                        .as_any()
                        .downcast_ref::<TimestampMillisecondArray>()
                        .unwrap();
                    let ms = arr.value(index);
                    (
                        ms.div_euclid(1000),
                        (ms.rem_euclid(1000) * 1_000_000) as u32,
                    )
                }
                datafusion::arrow::datatypes::TimeUnit::Microsecond => {
                    let arr = array
                        .as_any()
                        .downcast_ref::<TimestampMicrosecondArray>()
                        .unwrap();
                    let us = arr.value(index);
                    (
                        us.div_euclid(1_000_000),
                        (us.rem_euclid(1_000_000) * 1000) as u32,
                    )
                }
                datafusion::arrow::datatypes::TimeUnit::Nanosecond => {
                    let arr = array
                        .as_any()
                        .downcast_ref::<TimestampNanosecondArray>()
                        .unwrap();
                    let ns = arr.value(index);
                    (
                        ns.div_euclid(1_000_000_000),
                        ns.rem_euclid(1_000_000_000) as u32,
                    )
                }
            };

            timestamp_format::format_timestamp(timestamp_seconds, nanos)?
        }
        DataType::Time32(unit) | DataType::Time64(unit) => {
            use datafusion::arrow::datatypes::{
                Time32MillisecondType, Time32SecondType, Time64MicrosecondType,
                Time64NanosecondType, TimeUnit,
            };
            let (value, units_per_second): (i64, i64) = match unit {
                TimeUnit::Second => (
                    array.as_primitive::<Time32SecondType>().value(index).into(),
                    1,
                ),
                TimeUnit::Millisecond => (
                    array
                        .as_primitive::<Time32MillisecondType>()
                        .value(index)
                        .into(),
                    1_000,
                ),
                TimeUnit::Microsecond => (
                    array.as_primitive::<Time64MicrosecondType>().value(index),
                    1_000_000,
                ),
                TimeUnit::Nanosecond => (
                    array.as_primitive::<Time64NanosecondType>().value(index),
                    1_000_000_000,
                ),
            };
            // PostgreSQL `time` spans 00:00:00 to 24:00:00 inclusive.
            if !(0..=86_400 * units_per_second).contains(&value) {
                return Err(streamling_err!(
                    "{:?} value {value} is outside 00:00:00..=24:00:00 for PostgreSQL time",
                    array.data_type()
                )
                .into());
            }
            let seconds = value / units_per_second;
            // PostgreSQL `time` keeps microseconds and rounds extra input digits,
            // which turns 23:59:59.9999995 into 24:00:00. Truncate instead, like
            // the timestamp branch does.
            let micros = (value % units_per_second) * 1_000_000 / units_per_second;
            format!(
                "{:02}:{:02}:{:02}.{micros:06}",
                seconds / 3_600,
                seconds % 3_600 / 60,
                seconds % 60
            )
        }
        // Same rendering as the bind path: the unscaled integer with the
        // decimal point inserted at `scale`. `format!("{}", unscaled)` wrote
        // `1234` for a `Decimal128(10, 2)` holding 12.34.
        DataType::Decimal128(_, scale) => {
            let arr = array.as_any().downcast_ref::<Decimal128Array>().unwrap();
            super::value_binding::unscaled_to_numeric_string(&arr.value(index).to_string(), *scale)
        }
        DataType::Decimal256(_, scale) => {
            let arr = array.as_any().downcast_ref::<Decimal256Array>().unwrap();
            super::value_binding::unscaled_to_numeric_string(&arr.value(index).to_string(), *scale)
        }
        _ => {
            return Err(streamling_err!(
                "unsupported Arrow type for PostgreSQL extraction: {:?}",
                array.data_type()
            )
            .into());
        }
    };

    Ok(Some(value))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{
        Array, BinaryArray, BooleanArray, Decimal128Array, FixedSizeBinaryArray, Float64Array,
        Int64Array, StringArray, TimestampSecondArray, UInt64Array,
    };
    use std::sync::Arc;

    #[test]
    fn test_boolean_extraction() {
        let array: Arc<dyn Array> = Arc::new(BooleanArray::from(vec![true, false, true]));
        assert_eq!(
            extract_value_from_array(&array, 0).unwrap(),
            Some("true".to_string())
        );
        assert_eq!(
            extract_value_from_array(&array, 1).unwrap(),
            Some("false".to_string())
        );
    }

    #[test]
    fn test_int_extraction() {
        let array: Arc<dyn Array> = Arc::new(Int64Array::from(vec![1, -2, 3]));
        assert_eq!(
            extract_value_from_array(&array, 0).unwrap(),
            Some("1".to_string())
        );
        assert_eq!(
            extract_value_from_array(&array, 1).unwrap(),
            Some("-2".to_string())
        );
    }

    #[test]
    fn test_uint_extraction() {
        let array: Arc<dyn Array> =
            Arc::new(UInt64Array::from(vec![1, 2, 18446744073709551615u64]));
        assert_eq!(
            extract_value_from_array(&array, 0).unwrap(),
            Some("1".to_string())
        );
        assert_eq!(
            extract_value_from_array(&array, 2).unwrap(),
            Some("18446744073709551615".to_string())
        );
    }

    #[test]
    fn test_float_extraction() {
        let array: Arc<dyn Array> = Arc::new(Float64Array::from(vec![
            1.5,
            -2.5,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
        ]));
        assert_eq!(
            extract_value_from_array(&array, 0).unwrap(),
            Some("1.5".to_string())
        );
        assert_eq!(
            extract_value_from_array(&array, 1).unwrap(),
            Some("-2.5".to_string())
        );
        assert_eq!(
            extract_value_from_array(&array, 2).unwrap(),
            Some("NaN".to_string())
        );
        assert_eq!(
            extract_value_from_array(&array, 3).unwrap(),
            Some("Infinity".to_string())
        );
        assert_eq!(
            extract_value_from_array(&array, 4).unwrap(),
            Some("-Infinity".to_string())
        );
    }

    #[test]
    fn test_string_extraction() {
        let array: Arc<dyn Array> = Arc::new(StringArray::from(vec!["hello", "world", "test"]));
        assert_eq!(
            extract_value_from_array(&array, 0).unwrap(),
            Some("hello".to_string())
        );
        assert_eq!(
            extract_value_from_array(&array, 1).unwrap(),
            Some("world".to_string())
        );
    }

    #[test]
    fn test_binary_extraction() {
        let array: Arc<dyn Array> = Arc::new(BinaryArray::from(vec![
            &[0x41u8, 0x42, 0x43][..],
            &[0x01u8, 0x02][..],
        ]));
        let result = extract_value_from_array(&array, 0).unwrap();
        assert!(result.is_some());
        assert!(result.unwrap().starts_with("\\x"));
    }

    #[test]
    fn test_fixed_size_binary_extraction() {
        use arrow::buffer::Buffer;
        let array: Arc<dyn Array> = Arc::new(FixedSizeBinaryArray::new(
            3,
            Buffer::from(vec![0x41, 0x42, 0x43, 0x44, 0x45, 0x46]),
            None,
        ));
        let result = extract_value_from_array(&array, 0).unwrap();
        assert!(result.is_some());
        assert!(result.unwrap().starts_with("\\x"));
    }

    #[test]
    fn test_timestamp_extraction() {
        // Test timestamp second (epoch + 1000 seconds = 1970-01-01 00:16:40)
        let array: Arc<dyn Array> = Arc::new(TimestampSecondArray::from(vec![1000, 2000]));
        let result = extract_value_from_array(&array, 0).unwrap();
        assert_eq!(result, Some("1970-01-01 00:16:40".to_string()));

        // Test timestamp nanosecond (with fractional seconds)
        // Use a value that has fractional seconds: 1736067304123456789 nanoseconds
        let ns_array: Arc<dyn Array> = Arc::new(
            datafusion::arrow::array::TimestampNanosecondArray::from(vec![1736067304123456789i64]),
        );
        let ns_result = extract_value_from_array(&ns_array, 0).unwrap();
        assert!(ns_result.is_some());
        let timestamp_str = ns_result.unwrap();
        // Verify it's a valid timestamp format: YYYY-MM-DD HH:MM:SS or YYYY-MM-DD HH:MM:SS.ffffff
        assert!(timestamp_str.len() >= 19); // At least "YYYY-MM-DD HH:MM:SS"
        assert!(timestamp_str.chars().nth(4) == Some('-'));
        assert!(timestamp_str.chars().nth(7) == Some('-'));
        assert!(timestamp_str.chars().nth(10) == Some(' '));
        // This value has fractional seconds, so verify it includes them
        assert!(timestamp_str.contains('.'));
    }

    fn values(array: Arc<dyn Array>) -> Vec<Option<String>> {
        (0..array.len())
            .map(|i| extract_value_from_array(&array, i).unwrap())
            .collect()
    }

    #[test]
    fn test_time_extraction_every_unit() {
        use datafusion::arrow::array::{
            Time32MillisecondArray, Time32SecondArray, Time64MicrosecondArray,
            Time64NanosecondArray,
        };
        let s = |v: &str| Some(v.to_string());

        assert_eq!(
            values(Arc::new(Time32SecondArray::from(vec![
                Some(0),
                Some(86_399),
                None
            ]))),
            vec![s("00:00:00.000000"), s("23:59:59.000000"), None]
        );
        assert_eq!(
            values(Arc::new(Time32MillisecondArray::from(vec![
                Some(0),
                Some(86_399_999),
                None
            ]))),
            vec![s("00:00:00.000000"), s("23:59:59.999000"), None]
        );
        assert_eq!(
            values(Arc::new(Time64MicrosecondArray::from(vec![
                Some(0),
                Some(86_399_999_999),
                None
            ]))),
            vec![s("00:00:00.000000"), s("23:59:59.999999"), None]
        );
        // Sub-microsecond digits are truncated, never rounded up to 24:00:00.
        assert_eq!(
            values(Arc::new(Time64NanosecondArray::from(vec![
                Some(0),
                Some(86_399_999_999_000),
                Some(86_399_999_999_999),
                None
            ]))),
            vec![
                s("00:00:00.000000"),
                s("23:59:59.999999"),
                s("23:59:59.999999"),
                None
            ]
        );
    }

    #[test]
    fn test_time_out_of_range_is_an_error() {
        use datafusion::arrow::array::Time64NanosecondArray;
        let array: Arc<dyn Array> = Arc::new(Time64NanosecondArray::from(vec![-1]));
        assert!(extract_value_from_array(&array, 0).is_err());
    }

    /// PostgreSQL `time` accepts exactly one full day as `24:00:00`.
    #[test]
    fn test_time_full_day_is_24_00_00() {
        use datafusion::arrow::array::{
            Time32MillisecondArray, Time32SecondArray, Time64MicrosecondArray,
            Time64NanosecondArray,
        };
        let day = Some("24:00:00.000000".to_string());
        assert_eq!(
            values(Arc::new(Time32SecondArray::from(vec![86_400]))),
            vec![day.clone()]
        );
        assert_eq!(
            values(Arc::new(Time32MillisecondArray::from(vec![86_400_000]))),
            vec![day.clone()]
        );
        assert_eq!(
            values(Arc::new(Time64MicrosecondArray::from(vec![86_400_000_000]))),
            vec![day.clone()]
        );
        assert_eq!(
            values(Arc::new(Time64NanosecondArray::from(vec![
                86_400_000_000_000
            ]))),
            vec![day]
        );
    }

    /// Values outside `0..=86400 s` must fail, including ones that wrap
    /// around a 32-bit seconds count back into the day.
    #[test]
    fn test_time_outside_one_day_is_an_error() {
        use datafusion::arrow::array::{
            Time32MillisecondArray, Time32SecondArray, Time64MicrosecondArray,
            Time64NanosecondArray,
        };
        const WRAP_S: i64 = (1 << 32) + 3_600;
        let cases: Vec<Arc<dyn Array>> = vec![
            Arc::new(Time32SecondArray::from(vec![
                -1,
                86_401,
                i32::MAX,
                i32::MIN,
            ])),
            Arc::new(Time32MillisecondArray::from(vec![
                -1,
                86_400_001,
                i32::MAX,
                i32::MIN,
            ])),
            Arc::new(Time64MicrosecondArray::from(vec![
                -1,
                86_400_000_001,
                WRAP_S * 1_000_000,
                i64::MAX,
                i64::MIN,
            ])),
            Arc::new(Time64NanosecondArray::from(vec![
                -1,
                86_400_000_000_001,
                WRAP_S * 1_000_000_000,
                i64::MAX,
                i64::MIN,
            ])),
        ];
        for array in cases {
            for i in 0..array.len() {
                let got = extract_value_from_array(&array, i);
                assert!(
                    got.is_err(),
                    "{:?}[{i}] should be an error, got {got:?}",
                    array.data_type()
                );
            }
        }
    }

    #[test]
    fn test_timestamp_before_epoch_every_unit() {
        use datafusion::arrow::array::{
            TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
        };
        let s = |v: &str| Some(v.to_string());
        const S_1900: i64 = -2_208_988_800;

        assert_eq!(
            values(Arc::new(TimestampSecondArray::from(vec![
                Some(-1),
                Some(S_1900),
                Some(0),
                Some(1_736_067_304),
                None
            ]))),
            vec![
                s("1969-12-31 23:59:59"),
                s("1900-01-01 00:00:00"),
                s("1970-01-01 00:00:00"),
                s("2025-01-05 08:55:04"),
                None
            ]
        );
        assert_eq!(
            values(Arc::new(TimestampMillisecondArray::from(vec![
                Some(-1),
                Some(-500),
                Some(-1_000),
                Some(S_1900 * 1_000),
                Some(0),
                Some(1_736_067_304_123),
                None
            ]))),
            vec![
                s("1969-12-31 23:59:59.999000"),
                s("1969-12-31 23:59:59.500000"),
                s("1969-12-31 23:59:59"),
                s("1900-01-01 00:00:00"),
                s("1970-01-01 00:00:00"),
                s("2025-01-05 08:55:04.123000"),
                None
            ]
        );
        assert_eq!(
            values(Arc::new(TimestampMicrosecondArray::from(vec![
                Some(-1),
                Some(-500_000),
                Some(-1_000_000),
                Some(S_1900 * 1_000_000),
                Some(0),
                Some(1_736_067_304_123_456),
                None
            ]))),
            vec![
                s("1969-12-31 23:59:59.999999"),
                s("1969-12-31 23:59:59.500000"),
                s("1969-12-31 23:59:59"),
                s("1900-01-01 00:00:00"),
                s("1970-01-01 00:00:00"),
                s("2025-01-05 08:55:04.123456"),
                None
            ]
        );
        let ns = vec![
            Some(-1),
            Some(-500_000_000),
            Some(-1_000_000_000),
            Some(S_1900 * 1_000_000_000),
            Some(0),
            Some(1_736_067_304_123_456_789),
            None,
        ];
        let ns_expected = vec![
            s("1969-12-31 23:59:59.999999"),
            s("1969-12-31 23:59:59.500000"),
            s("1969-12-31 23:59:59"),
            s("1900-01-01 00:00:00"),
            s("1970-01-01 00:00:00"),
            s("2025-01-05 08:55:04.123456"),
            None,
        ];
        assert_eq!(
            values(Arc::new(TimestampNanosecondArray::from(ns.clone()))),
            ns_expected
        );
        assert_eq!(
            values(Arc::new(
                TimestampNanosecondArray::from(ns).with_timezone("UTC")
            )),
            ns_expected
        );
    }

    #[test]
    fn test_date64_before_epoch() {
        use datafusion::arrow::array::Date64Array;
        let s = |v: &str| Some(v.to_string());
        assert_eq!(
            values(Arc::new(Date64Array::from(vec![
                Some(-1),
                Some(-86_400_000),
                Some(-86_400_001),
                Some(0),
                None
            ]))),
            vec![
                s("1969-12-31"),
                s("1969-12-31"),
                s("1969-12-30"),
                s("1970-01-01"),
                None
            ]
        );
    }

    /// Runs on a thread so a value that makes the formatter loop shows up as
    /// a failure instead of a hung test run.
    fn extract_with_timeout(array: Arc<dyn Array>) -> Option<Result<Option<String>>> {
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = tx.send(extract_value_from_array(&array, 0));
        });
        rx.recv_timeout(std::time::Duration::from_secs(5)).ok()
    }

    /// PostgreSQL `timestamp` covers 4714-11-24 BC..=294276-12-31; anything
    /// else must be a clear error, never a panic, an endless loop, or text
    /// PostgreSQL rejects forever.
    #[test]
    fn test_timestamp_outside_postgres_range_is_an_error() {
        use datafusion::arrow::array::{Date32Array, TimestampNanosecondArray};
        const S_YEAR_1: i64 = -62_135_596_800;
        const S_YEAR_294277: i64 = 9_224_318_016_000;
        const S_4714_11_24_BC: i64 = -2_440_588 * 86_400;
        let cases: Vec<Arc<dyn Array>> = vec![
            Arc::new(TimestampSecondArray::from(vec![S_4714_11_24_BC - 1])),
            Arc::new(TimestampSecondArray::from(vec![S_YEAR_294277])),
            Arc::new(TimestampSecondArray::from(vec![i64::MIN])),
            Arc::new(TimestampSecondArray::from(vec![i64::MAX])),
            Arc::new(Date32Array::from(vec![-2_440_589])),
        ];
        for array in cases {
            let data_type = array.data_type().clone();
            let got = extract_with_timeout(array);
            assert!(
                matches!(got, Some(Err(_))),
                "{data_type:?} should be an error, got {got:?}"
            );
        }

        let in_range: Vec<(Arc<dyn Array>, &str)> = vec![
            (
                Arc::new(TimestampSecondArray::from(vec![S_YEAR_1])),
                "0001-01-01 00:00:00",
            ),
            (
                Arc::new(TimestampSecondArray::from(vec![S_YEAR_294277 - 1])),
                "294276-12-31 23:59:59",
            ),
            (
                Arc::new(TimestampNanosecondArray::from(vec![i64::MIN])),
                "1677-09-21 00:12:43.145224",
            ),
            (
                Arc::new(TimestampSecondArray::from(vec![S_YEAR_1 - 1])),
                "0001-12-31 23:59:59 BC",
            ),
            (
                Arc::new(TimestampSecondArray::from(vec![S_4714_11_24_BC])),
                "4714-11-24 00:00:00 BC",
            ),
            (Arc::new(Date32Array::from(vec![-719_162])), "0001-01-01"),
            (Arc::new(Date32Array::from(vec![-719_163])), "0001-12-31 BC"),
        ];
        for (array, expected) in in_range {
            assert_eq!(
                extract_with_timeout(array).map(|r| r.unwrap()),
                Some(Some(expected.to_string()))
            );
        }
    }

    #[test]
    fn test_null_extraction() {
        let array: Arc<dyn Array> = Arc::new(Int64Array::from(vec![Some(1), None, Some(3)]));
        assert_eq!(
            extract_value_from_array(&array, 0).unwrap(),
            Some("1".to_string())
        );
        assert_eq!(extract_value_from_array(&array, 1).unwrap(), None);
        assert_eq!(
            extract_value_from_array(&array, 2).unwrap(),
            Some("3".to_string())
        );
    }

    #[test]
    fn test_decimal_extraction() {
        let array: Arc<dyn Array> = Arc::new(
            Decimal128Array::from(vec![12345i128])
                .with_precision_and_scale(10, 2)
                .unwrap(),
        );
        let result = extract_value_from_array(&array, 0).unwrap();
        assert!(result.is_some());
    }

    #[test]
    #[should_panic(expected = "Trying to access an element")]
    fn test_invalid_index() {
        let array: Arc<dyn Array> = Arc::new(Int64Array::from(vec![1, 2]));
        // Index 2 is out of bounds - should panic
        let _ = extract_value_from_array(&array, 2).unwrap();
    }
}
