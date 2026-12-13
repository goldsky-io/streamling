//! Sliding Float64 SUM with the same (nullable sum, non-null count) recovery
//! representation as DataFusion. A new Arrow batch continues the ordered fold.
use arrow::array::{Array, ArrayRef, AsArray};
use arrow::datatypes::{Float64Type, UInt64Type};
use datafusion::common::{Result, ScalarValue, exec_err};
use datafusion::logical_expr::Accumulator;

#[derive(Debug, Default)]
pub(super) struct OrderedFloatSum {
    sum: f64,
    count: u64,
}

impl Accumulator for OrderedFloatSum {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let values = values[0].as_primitive::<Float64Type>();
        for value in values.iter().flatten() {
            self.sum += value;
        }
        self.count += (values.len() - values.null_count()) as u64;
        Ok(())
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let values = values[0].as_primitive::<Float64Type>();
        let Some(count) = self
            .count
            .checked_sub((values.len() - values.null_count()) as u64)
        else {
            return exec_err!("cannot retract more non-null values than the SUM contains");
        };
        for value in values.iter().flatten() {
            self.sum -= value;
        }
        self.count = count;
        if count == 0 {
            self.sum = 0.;
        }
        Ok(())
    }

    fn supports_retract_batch(&self) -> bool {
        true
    }
    fn size(&self) -> usize {
        std::mem::size_of::<Self>()
    }
    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(ScalarValue::Float64((self.count > 0).then_some(self.sum)))
    }
    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![self.evaluate()?, self.count.into()])
    }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        for sum in states[0].as_primitive::<Float64Type>().iter().flatten() {
            self.sum += sum;
        }
        self.count += states[1]
            .as_primitive::<UInt64Type>()
            .iter()
            .flatten()
            .sum::<u64>();
        Ok(())
    }
}
