//! The values of a range column as bytes that sort like them, for a storage to
//! index.
use super::*;
use arrow::array::AsArray;
use arrow::compute::cast;
use arrow::datatypes::{
    DECIMAL256_MAX_PRECISION, DataType, Decimal256Type, Float64Type, Int64Type, UInt64Type,
};

/// A place in the order of a namespace's saved rows by range value, then key
/// hash.
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct RangePosition {
    pub range: Vec<u8>,
    /// Empty before the first key of `range`.
    pub key: Vec<u8>,
}

/// Each of `values` as bytes, or `None` for a type that has none. A null is
/// empty, so it sorts before every value: a window evicts nulls too.
///
/// Rows are saved with these bytes, so they must never change.
pub(super) fn encode_range(values: &dyn Array) -> Result<Option<Vec<Vec<u8>>>> {
    const SIGN: u64 = 1 << 63;
    let encoded = match values.data_type() {
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::Date32
        | DataType::Date64
        | DataType::Time32(_)
        | DataType::Time64(_)
        | DataType::Timestamp(_, _)
        | DataType::Duration(_) => {
            let values = cast(values, &DataType::Int64)?;
            let values = values.as_primitive::<Int64Type>().iter();
            values
                .map(|value| value.map(|v| (v as u64 ^ SIGN).to_be_bytes().to_vec()))
                .map(Option::unwrap_or_default)
                .collect()
        }
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => {
            let values = cast(values, &DataType::UInt64)?;
            let values = values.as_primitive::<UInt64Type>().iter();
            values
                .map(|value| value.map(|v| v.to_be_bytes().to_vec()))
                .map(Option::unwrap_or_default)
                .collect()
        }
        // The total order that Arrow compares floats by.
        DataType::Float16 | DataType::Float32 | DataType::Float64 => {
            let values = cast(values, &DataType::Float64)?;
            let values = values.as_primitive::<Float64Type>().iter();
            let sortable = |bits: u64| if bits & SIGN == 0 { bits ^ SIGN } else { !bits };
            values
                .map(|value| value.map(|v| sortable(v.to_bits()).to_be_bytes().to_vec()))
                .map(Option::unwrap_or_default)
                .collect()
        }
        DataType::Decimal32(_, scale)
        | DataType::Decimal64(_, scale)
        | DataType::Decimal128(_, scale)
        | DataType::Decimal256(_, scale) => {
            let wide = DataType::Decimal256(DECIMAL256_MAX_PRECISION, *scale);
            let values = cast(values, &wide)?;
            let values = values.as_primitive::<Decimal256Type>().iter();
            values
                .map(|value| {
                    value.map(|v| {
                        let mut bytes = v.to_be_bytes().to_vec();
                        bytes[0] ^= 0x80;
                        bytes
                    })
                })
                .map(Option::unwrap_or_default)
                .collect()
        }
        _ => return Ok(None),
    };
    Ok(Some(encoded))
}

/// Before the first row whose value isn't below `bound`, or isn't at or below
/// it when `inclusive`.
pub(super) fn position_of(bound: &ScalarValue, inclusive: bool) -> Result<Option<RangePosition>> {
    let Some(mut range) = encode_range(&bound.to_array()?)? else {
        return Ok(None);
    };
    let mut range = range.pop().unwrap_or_default();
    if inclusive {
        // Longer than `bound`'s bytes, so right after them.
        range.push(0);
    }
    Ok(Some(RangePosition {
        range,
        key: Vec::new(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{
        Date32Array, Decimal32Array, Decimal128Array, Decimal256Array, DurationSecondArray,
        Float32Array, Float64Array, Int8Array, StringArray, Time32SecondArray,
        TimestampNanosecondArray, UInt8Array, UInt64Array,
    };
    use arrow::datatypes::i256;

    #[test]
    fn values_sort_like_their_bytes() {
        let wide = i256::from_i128(i128::MAX);
        let ascending: Vec<ArrayRef> = vec![
            Arc::new(Int8Array::from(vec![
                None,
                Some(-128),
                Some(-1),
                Some(0),
                Some(127),
            ])),
            Arc::new(UInt8Array::from(vec![None, Some(0), Some(1), Some(255)])),
            Arc::new(UInt64Array::from(vec![0, 1, u64::MAX])),
            Arc::new(Date32Array::from(vec![-400, -1, 0, 20_000])),
            Arc::new(Time32SecondArray::from(vec![0, 256, 86_399])),
            Arc::new(
                TimestampNanosecondArray::from(vec![i64::MIN, -1, 0, i64::MAX])
                    .with_timezone("UTC"),
            ),
            Arc::new(DurationSecondArray::from(vec![-5, 0, 5])),
            Arc::new(Float64Array::from(vec![
                None,
                Some(-f64::NAN),
                Some(f64::NEG_INFINITY),
                Some(-1.5),
                Some(-0.0),
                Some(0.0),
                Some(f64::MIN_POSITIVE),
                Some(1.5),
                Some(f64::INFINITY),
                Some(f64::NAN),
            ])),
            Arc::new(Float32Array::from(vec![
                f32::NEG_INFINITY,
                -1.0,
                0.1,
                f32::NAN,
            ])),
            Arc::new(
                Decimal32Array::from(vec![-5, 0, 5])
                    .with_precision_and_scale(9, 2)
                    .unwrap(),
            ),
            Arc::new(
                Decimal128Array::from(vec![-(10_i128.pow(37)), -1, 0, 1, 10_i128.pow(37)])
                    .with_precision_and_scale(38, 10)
                    .unwrap(),
            ),
            Arc::new(
                Decimal256Array::from(vec![wide.wrapping_neg(), i256::ZERO, i256::ONE, wide])
                    .with_precision_and_scale(76, 0)
                    .unwrap(),
            ),
        ];
        for values in ascending {
            let encoded = encode_range(&values).unwrap().unwrap();
            assert_eq!(encoded.len(), values.len());
            assert!(
                encoded.is_sorted_by(|a, b| a < b),
                "{values:?}: {encoded:?}"
            );
            let converter = RowConverter::new(vec![SortField::new(values.data_type().clone())]);
            let rows = converter
                .unwrap()
                .convert_columns(&[Arc::clone(&values)])
                .unwrap();
            assert!(
                (1..rows.num_rows()).all(|i| rows.row(i - 1) < rows.row(i)),
                "{values:?}"
            );
        }
        assert!(
            encode_range(&StringArray::from(vec!["a"]))
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn a_position_is_between_the_rows_on_its_sides() {
        let encoded = encode_range(&Int8Array::from(vec![None, Some(4), Some(5), Some(6)]));
        let rows = encoded
            .unwrap()
            .unwrap()
            .into_iter()
            .map(|range| RangePosition {
                range,
                key: vec![0; 32],
            });
        let rows: Vec<_> = rows.collect();
        let below = |inclusive| {
            let end = position_of(&ScalarValue::Int8(Some(5)), inclusive)
                .unwrap()
                .unwrap();
            rows.iter().filter(|row| **row < end).count()
        };
        assert_eq!((below(false), below(true)), (2, 3));
        assert!(rows.iter().all(|row| *row > RangePosition::default()));
    }
}
