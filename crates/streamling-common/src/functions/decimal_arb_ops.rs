//! Scalar UDFs for the `streamling.decimal_arb` extension type.
//!
//! An `ExprPlanner` lets DataFusion's native operator surface dispatch to
//! these UDFs — see `decimal_arb_coercion.rs`.
//!
//! Beyond the arithmetic and comparison UDFs, this module exposes the one
//! helper sinks need today:
//!
//! - `DecimalArbToStringFunc` (`decimal_arb_to_string`) — converts a
//!   `LargeBinary` decimal_arb column into a `Utf8` column of canonical
//!   decimal strings. Used by Postgres / ClickHouse-string / JSON sinks
//!   to project decimal_arb to a bind-friendly form before the per-row
//!   binding path (which has no Field-metadata access).

use crate::formats::decimal_arb_text::{
    decimal_arb_leaves_as_text_field, decimal_arb_leaves_to_text, type_contains_decimal_arb,
};
use crate::types::decimal_arb::{
    DecimalArbArrayBuilder, DecimalArbType, DecimalArbValue, MAX_PRECISION,
};
use crate::{streamling_user_bail, streamling_user_err};
use arrow::array::{
    Array, ArrayData, ArrayRef, BooleanBuilder, LargeBinaryArray, LargeBinaryBuilder, StringBuilder,
};
use arrow_schema::FieldRef;
use bigdecimal::{BigDecimal, RoundingMode};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::Result;
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use num_bigint::BigInt;
use num_traits::{Signed, Zero};
use std::cmp::Ordering;
use std::sync::Arc;

/// Default scale for `decimal_arb_div` results (matches Postgres NUMERIC default).
pub const DEFAULT_DIV_SCALE: u32 = 18;

/// Cap a precision computation at `MAX_PRECISION` so widening rules don't
/// overflow the type's documented sanity guard.
fn cap_precision(p: u32) -> u32 {
    p.min(MAX_PRECISION)
}

/// Compute output `(precision, scale)` for the given binary op kind.
#[derive(Debug, Clone, Copy)]
enum BinaryOpKind {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
}

fn output_precision_scale(kind: BinaryOpKind, p1: u32, s1: u32, p2: u32, s2: u32) -> (u32, u32) {
    match kind {
        BinaryOpKind::Add | BinaryOpKind::Sub => {
            let s_out = s1.max(s2);
            let int1 = p1.saturating_sub(s1);
            let int2 = p2.saturating_sub(s2);
            let p_out = cap_precision(int1.max(int2) + s_out + 1);
            (p_out, s_out)
        }
        BinaryOpKind::Mul => {
            let p_out = cap_precision(p1 + p2 + 1);
            // Cap the scale at the (already-capped) precision: when widening
            // pushes `p1 + p2 + 1` past `MAX_PRECISION`, an uncapped
            // `s1 + s2` could exceed `p_out` and trip the
            // "scale cannot exceed precision" guard in `validate_precision_scale`,
            // turning a representable product into a runtime error.
            let s_out = (s1 + s2).min(p_out);
            (p_out, s_out)
        }
        BinaryOpKind::Div => {
            let s_out = s1.max(DEFAULT_DIV_SCALE);
            let int1 = p1.saturating_sub(s1);
            let p_out = cap_precision(int1 + s2 + s_out);
            (p_out, s_out)
        }
        BinaryOpKind::Mod => {
            let s_out = s1.max(s2);
            let int1 = p1.saturating_sub(s1);
            let int2 = p2.saturating_sub(s2);
            let p_out = cap_precision(int1.min(int2) + s_out);
            (p_out, s_out)
        }
    }
}

/// Read `(precision, scale)` from a `decimal_arb` field, or error with a
/// caller-friendly message if the field is not `decimal_arb`.
fn require_decimal_arb_field(field: &arrow_schema::Field, op_name: &str) -> Result<(u32, u32)> {
    DecimalArbType::precision_scale_from_field(field).ok_or_else(|| {
        datafusion::error::DataFusionError::from(streamling_user_err!(
            "{}: input field '{}' is not a streamling.decimal_arb column",
            op_name,
            field.name(),
        ))
    })
}

/// Is `field` a `LargeBinary` that does not say what it holds: bytes, or a
/// decimal_arb that lost its metadata, or the scale in it (a `UNION` keeps what
/// its branches agree on)?
pub(super) fn bare_large_binary(field: &arrow_schema::Field) -> bool {
    field.data_type() == &DataType::LargeBinary
        && if DecimalArbType::is_decimal_arb_field(field) {
            DecimalArbType::precision_scale_from_field(field).is_none()
        } else {
            field.extension_type_name().is_none()
        }
}

/// Is `field` text with the metadata of a decimal_arb? `nvl` coerces one to
/// text, and `DecimalArbBuiltinShim` keeps the metadata: the analyzer makes the
/// call return the decimal_arb.
pub(super) fn text_of_decimal_arb(field: &arrow_schema::Field) -> bool {
    matches!(
        field.data_type(),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    ) && DecimalArbType::is_decimal_arb_field(&field.clone().with_data_type(DataType::LargeBinary))
}

/// May `field` turn out to be decimal_arb once the analyzer has settled what
/// is below it? While SQL is planned, `CASE`, a subscript or a derived table
/// of them declare the bare storage.
pub(super) fn undeclared_decimal_arb(field: &arrow_schema::Field) -> bool {
    bare_large_binary(field) || text_of_decimal_arb(field)
}

/// The functions behind the operators of SQL. The planner calls them on a
/// [`bare_large_binary`] too, which they accept until the analyzer knows what
/// it is; see [`check_operands`].
const OPERATORS: [&str; 11] = [
    "decimal_arb_add",
    "decimal_arb_sub",
    "decimal_arb_mul",
    "decimal_arb_div",
    "decimal_arb_mod",
    "decimal_arb_eq",
    "decimal_arb_neq",
    "decimal_arb_lt",
    "decimal_arb_lte",
    "decimal_arb_gt",
    "decimal_arb_gte",
];

/// Refuse to call an operator on bytes.
pub(super) fn check_operands(function: &str, operands: &[FieldRef]) -> Result<()> {
    if OPERATORS.contains(&function) {
        for operand in operands {
            require_decimal_arb_field(operand, function)?;
        }
    }
    Ok(())
}

/// Decode a `LargeBinaryArray` value at the given `scale`. Returns `None`
/// for nulls.
fn decode_value(
    array: &LargeBinaryArray,
    idx: usize,
    scale: u32,
) -> Result<Option<DecimalArbValue>> {
    if array.is_null(idx) {
        return Ok(None);
    }
    let bytes = array.value(idx);
    Ok(Some(DecimalArbValue::from_canonical_bytes_at_scale(
        bytes, scale,
    )?))
}

/// Result length for a binary op given two (possibly broadcast) operand
/// lengths. A length-1 operand is a scalar that broadcasts to the *other*
/// operand's length. Critically this yields 0 for an empty batch even when the
/// other operand is a broadcast scalar — `max(0, 1)` would wrongly give 1 and
/// then read `value(0)` out of an empty column (the F1 empty-batch panic).
fn broadcast_len(left: usize, right: usize) -> usize {
    match (left, right) {
        (1, n) => n,
        (n, 1) => n,
        (a, b) => a.max(b),
    }
}

/// Build the output `Field` for a unary or binary `decimal_arb` op.
fn build_output_field(name: &str, precision: u32, scale: u32) -> Result<FieldRef> {
    let field = DecimalArbType::field(name, precision, scale, true)?;
    Ok(Arc::new(field))
}

/// `build_output_field` plus the `native_int_kind` hint, when the result is
/// still integer-shaped (`scale == 0`). `UInt256 + UInt256` is a
/// UInt256-shaped value as far as a ClickHouse sink is concerned — the sink
/// range-checks every value on write — and dropping the hint turned `a + b`
/// over two such columns into a config-load rejection where the retired
/// `u256_add` produced a `UInt256` column.
fn build_output_field_with_hint(
    name: &str,
    precision: u32,
    scale: u32,
    hint: Option<crate::types::decimal_arb::NativeIntKind>,
) -> Result<FieldRef> {
    decimal_arb_field_with_hint(name, precision, scale, true, hint)
}

/// A decimal_arb field carrying `hint` when the result is integer-shaped; a
/// fractional result never carries one, whatever its inputs had.
fn decimal_arb_field_with_hint(
    name: &str,
    precision: u32,
    scale: u32,
    nullable: bool,
    hint: Option<crate::types::decimal_arb::NativeIntKind>,
) -> Result<FieldRef> {
    let field = DecimalArbType::field(name, precision, scale, nullable)?;
    let field = match hint {
        Some(kind) if scale == 0 => DecimalArbType::with_native_int_kind(field, kind)?,
        _ => field,
    };
    Ok(Arc::new(field))
}

/// The `native_int_kind` a set of decimal_arb inputs agree on.
///
/// An input without a hint does not strip the others': the common shape is a
/// hinted column next to a planner-coerced literal (`balance + 1`,
/// `COALESCE(value, 0)`), which the retired `u256_add` accepted as a
/// `UInt256`. Two different hints (`u256` next to `i256`) have no single
/// native type, so the result carries none. The ClickHouse sink range-checks
/// every value on write, so a kept hint can only fail loudly, never store a
/// wrong value.
pub(crate) fn agreed_native_int_kind<'a>(
    fields: impl IntoIterator<Item = &'a arrow_schema::Field>,
) -> Option<crate::types::decimal_arb::NativeIntKind> {
    let mut agreed = None;
    for field in fields {
        match (agreed, DecimalArbType::native_int_kind_from_field(field)) {
            (_, None) => {}
            (None, Some(kind)) => agreed = Some(kind),
            (Some(have), Some(kind)) if have == kind => {}
            (Some(_), Some(_)) => return None,
        }
    }
    agreed
}

/// An optional trailing `native_int_kind` literal argument (`'u256'` /
/// `'i256'`) at `index`: `None` when the call has no such argument, an error
/// when it is not a known kind or not a literal.
fn read_native_int_hint_arg(
    args: &ReturnFieldArgs,
    index: usize,
    fn_name: &str,
) -> Result<Option<crate::types::decimal_arb::NativeIntKind>> {
    if args.arg_fields.len() <= index {
        return Ok(None);
    }
    match args.scalar_arguments.get(index).copied().flatten() {
        Some(datafusion::scalar::ScalarValue::Utf8(Some(raw))) => {
            crate::types::decimal_arb::NativeIntKind::parse(raw)
                .map(Some)
                .ok_or_else(|| {
                    datafusion::error::DataFusionError::from(streamling_user_err!(
                        "{}: native_int_kind must be 'u256' or 'i256' (got '{}')",
                        fn_name,
                        raw,
                    ))
                })
        }
        _ => Err(datafusion::error::DataFusionError::from(
            streamling_user_err!(
                "{}: native_int_kind must be a string literal at planning time",
                fn_name,
            ),
        )),
    }
}

/// Shared invoker for binary `decimal_arb` ops. Decodes inputs at their
/// column scales, applies `op_fn`, encodes the result at the output scale
/// (with half-to-even rounding for excess fractional digits), and emits a
/// `LargeBinaryArray`.
/// Exact `a / b` rounded half-even **once**, directly at `scale`.
///
/// `BigDecimal`'s `/` picks its own result scale, so the previous
/// "round the dividend, divide, round the quotient" shape rounded twice and
/// truncated the quotient before the second rounding ever saw it — a wide
/// dividend over a small divisor lost every fractional digit, and a value one
/// ulp past a half-even tie rounded the wrong way. Working in integers keeps
/// the quotient exact until the single rounding at the output scale.
///
/// With `a = n·10⁻ˢᵃ` and `b = d·10⁻ˢᵇ`, the quotient at `scale` is
/// `round(n·10^(scale + sb - sa) / d)`; the power of ten is applied to
/// whichever side keeps both operands integral.
pub fn exact_div_at_scale(a: &BigDecimal, b: &BigDecimal, scale: u32) -> BigDecimal {
    let (mut n, sa) = a.as_bigint_and_exponent();
    let (mut d, sb) = b.as_bigint_and_exponent();

    let shift = i64::from(scale) + sb - sa;
    if shift >= 0 {
        n *= BigInt::from(10).pow(shift as u32);
    } else {
        d *= BigInt::from(10).pow((-shift) as u32);
    }

    let negative = n.is_negative() != d.is_negative();
    let n = n.abs();
    let d = d.abs();

    let mut q = &n / &d;
    // Half-even: round up when the remainder is past the midpoint, or exactly
    // at it with an odd quotient.
    let twice_remainder = (&n % &d) * 2;
    if twice_remainder > d || (twice_remainder == d && q.bit(0)) {
        q += 1;
    }
    if negative {
        q = -q;
    }
    BigDecimal::new(q, i64::from(scale))
}

fn invoke_binary<O>(
    args: ScalarFunctionArgs,
    op_name: &'static str,
    kind: BinaryOpKind,
    op_fn: O,
) -> Result<ColumnarValue>
where
    O: Fn(&BigDecimal, &BigDecimal, u32) -> Result<BigDecimal>,
{
    if args.args.len() != 2 {
        streamling_user_bail!("{} requires two arguments", op_name);
    }
    if args.arg_fields.len() != 2 {
        streamling_user_bail!("{} requires two input fields", op_name);
    }
    let (p1, s1) = require_decimal_arb_field(args.arg_fields[0].as_ref(), op_name)?;
    let (p2, s2) = require_decimal_arb_field(args.arg_fields[1].as_ref(), op_name)?;
    let (p_out, s_out) = output_precision_scale(kind, p1, s1, p2, s2);
    let product_scale_capped = matches!(kind, BinaryOpKind::Mul) && s1 + s2 > s_out;

    let left = downcast_decimal_arb_array(&args.args[0], op_name, "left")?;
    let right = downcast_decimal_arb_array(&args.args[1], op_name, "right")?;

    let len = broadcast_len(left.len(), right.len());
    let column = args.return_field.name();
    let mut builder = DecimalArbArrayBuilder::with_capacity(len, column, p_out, s_out)?;
    for i in 0..len {
        let li = if left.len() == 1 { 0 } else { i };
        let ri = if right.len() == 1 { 0 } else { i };
        let lhs = decode_value(&left, li, s1)?;
        let rhs = decode_value(&right, ri, s2)?;
        match (lhs, rhs) {
            (Some(a), Some(b)) => {
                let result = op_fn(a.as_bigdecimal(), b.as_bigdecimal(), s_out)?;
                let rounded = result.with_scale_round(s_out as i64, RoundingMode::HalfEven);
                // A product's scale is exactly `s1 + s2`; it is only ever
                // narrower because `MAX_PRECISION` capped it. Rounding to that
                // cap is not a defined narrowing like division's output scale —
                // it silently rewrites the value, and for a small enough product
                // rewrites it to zero. Refuse instead of corrupting.
                if product_scale_capped && rounded != result {
                    streamling_user_bail!(
                        "{}: product needs scale {} but decimal_arb caps precision at {} \
                         (scale {}); the exact result is not representable",
                        op_name,
                        s1 + s2,
                        MAX_PRECISION,
                        s_out,
                    );
                }
                builder.append_value(&DecimalArbValue::from_bigdecimal(rounded))?;
            }
            _ => builder.append_null(),
        }
    }
    let array = builder.finish();
    let (raw, _, _) = array.into_inner();
    Ok(ColumnarValue::Array(Arc::new(raw)))
}

fn downcast_decimal_arb_array(
    cv: &ColumnarValue,
    op_name: &str,
    side: &str,
) -> Result<LargeBinaryArray> {
    let array = match cv {
        ColumnarValue::Array(arr) => arr.clone(),
        ColumnarValue::Scalar(scalar) => scalar.to_array()?,
    };
    array
        .as_any()
        .downcast_ref::<LargeBinaryArray>()
        .cloned()
        .ok_or_else(|| {
            datafusion::error::DataFusionError::from(streamling_user_err!(
                "{} expects LargeBinary input for {} operand (got {:?})",
                op_name,
                side,
                array.data_type()
            ))
        })
}

/// Macro-free expansion of a binary-op ScalarUDF. Takes a unique struct
/// name, the SQL function name, the kind for output-precision rules, and a
/// closure-style `BigDecimal × BigDecimal → BigDecimal` body.
macro_rules! decimal_arb_binary_op {
    ($struct_name:ident, $sql_name:literal, $kind:expr, $op:expr) => {
        #[derive(Debug, PartialEq, Eq, Hash)]
        pub struct $struct_name {
            signature: Signature,
        }

        impl Default for $struct_name {
            fn default() -> Self {
                Self::new()
            }
        }

        impl $struct_name {
            pub fn new() -> Self {
                Self {
                    signature: Signature::one_of(
                        vec![TypeSignature::Exact(vec![
                            DataType::LargeBinary,
                            DataType::LargeBinary,
                        ])],
                        Volatility::Immutable,
                    ),
                }
            }
        }

        impl ScalarUDFImpl for $struct_name {
            fn name(&self) -> &str {
                $sql_name
            }
            fn signature(&self) -> &Signature {
                &self.signature
            }
            fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
                Ok(DataType::LargeBinary)
            }
            fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
                if args.arg_fields.iter().any(|f| bare_large_binary(f)) {
                    return Ok(Arc::new(arrow_schema::Field::new(
                        self.name(),
                        DataType::LargeBinary,
                        true,
                    )));
                }
                let (p1, s1) = require_decimal_arb_field(args.arg_fields[0].as_ref(), $sql_name)?;
                let (p2, s2) = require_decimal_arb_field(args.arg_fields[1].as_ref(), $sql_name)?;
                let (p_out, s_out) = output_precision_scale($kind, p1, s1, p2, s2);
                let hint = agreed_native_int_kind([
                    args.arg_fields[0].as_ref(),
                    args.arg_fields[1].as_ref(),
                ]);
                build_output_field_with_hint(self.name(), p_out, s_out, hint)
            }
            fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
                invoke_binary(args, $sql_name, $kind, $op)
            }
        }
    };
}

decimal_arb_binary_op!(
    DecimalArbAddFunc,
    "decimal_arb_add",
    BinaryOpKind::Add,
    |a: &BigDecimal, b: &BigDecimal, _s_out: u32| Ok(a + b)
);

decimal_arb_binary_op!(
    DecimalArbSubFunc,
    "decimal_arb_sub",
    BinaryOpKind::Sub,
    |a: &BigDecimal, b: &BigDecimal, _s_out: u32| Ok(a - b)
);

decimal_arb_binary_op!(
    DecimalArbMulFunc,
    "decimal_arb_mul",
    BinaryOpKind::Mul,
    |a: &BigDecimal, b: &BigDecimal, _s_out: u32| Ok(a * b)
);

decimal_arb_binary_op!(
    DecimalArbDivFunc,
    "decimal_arb_div",
    BinaryOpKind::Div,
    |a: &BigDecimal, b: &BigDecimal, s_out: u32| {
        if b.is_zero() {
            return Err(datafusion::error::DataFusionError::from(
                streamling_user_err!("decimal_arb_div: division by zero"),
            ));
        }
        // Exact quotient, rounded half-even once at the output scale. The
        // outer `with_scale_round(s_out)` in `invoke_binary` is then a no-op.
        Ok(exact_div_at_scale(a, b, s_out))
    }
);

decimal_arb_binary_op!(
    DecimalArbModFunc,
    "decimal_arb_mod",
    BinaryOpKind::Mod,
    |a: &BigDecimal, b: &BigDecimal, _s_out: u32| {
        if b.is_zero() {
            return Err(datafusion::error::DataFusionError::from(
                streamling_user_err!("decimal_arb_mod: modulo by zero"),
            ));
        }
        Ok(a % b)
    }
);

// =====================================================================
// Unary ops: neg, abs
// =====================================================================

fn invoke_unary<O>(
    args: ScalarFunctionArgs,
    op_name: &'static str,
    op_fn: O,
) -> Result<ColumnarValue>
where
    O: Fn(&BigDecimal) -> BigDecimal,
{
    if args.args.len() != 1 {
        streamling_user_bail!("{} requires one argument", op_name);
    }
    let (p, s) = require_decimal_arb_field(args.arg_fields[0].as_ref(), op_name)?;
    let input = downcast_decimal_arb_array(&args.args[0], op_name, "input")?;
    let len = input.len();
    let column = args.return_field.name();
    let mut builder = DecimalArbArrayBuilder::with_capacity(len, column, p, s)?;
    for i in 0..len {
        match decode_value(&input, i, s)? {
            None => builder.append_null(),
            Some(v) => {
                let result = op_fn(v.as_bigdecimal());
                builder.append_value(&DecimalArbValue::from_bigdecimal(result))?;
            }
        }
    }
    let (raw, _, _) = builder.finish().into_inner();
    Ok(ColumnarValue::Array(Arc::new(raw)))
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct DecimalArbNegFunc {
    signature: Signature,
}

impl Default for DecimalArbNegFunc {
    fn default() -> Self {
        Self::new()
    }
}

impl DecimalArbNegFunc {
    pub fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![TypeSignature::Exact(vec![DataType::LargeBinary])],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for DecimalArbNegFunc {
    fn name(&self) -> &str {
        "decimal_arb_neg"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::LargeBinary)
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let input = args.arg_fields[0].as_ref();
        let (p, s) = require_decimal_arb_field(input, self.name())?;
        // Negating a native integer gives a signed one: `-x` over a `u256` or
        // an `i256` column is Int256-shaped. A value that does not fit fails
        // the ClickHouse write loudly, like any other hinted column.
        let hint = DecimalArbType::native_int_kind_from_field(input)
            .map(|_| crate::types::decimal_arb::NativeIntKind::I256);
        build_output_field_with_hint(self.name(), p, s, hint)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        invoke_unary(args, "decimal_arb_neg", |v| -v.clone())
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct DecimalArbAbsFunc {
    signature: Signature,
}

impl Default for DecimalArbAbsFunc {
    fn default() -> Self {
        Self::new()
    }
}

impl DecimalArbAbsFunc {
    pub fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![TypeSignature::Exact(vec![DataType::LargeBinary])],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for DecimalArbAbsFunc {
    fn name(&self) -> &str {
        "decimal_arb_abs"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::LargeBinary)
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let input = args.arg_fields[0].as_ref();
        let (p, s) = require_decimal_arb_field(input, self.name())?;
        // |x| stays within the input's native type.
        let hint = DecimalArbType::native_int_kind_from_field(input);
        build_output_field_with_hint(self.name(), p, s, hint)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        invoke_unary(args, "decimal_arb_abs", |v| v.abs())
    }
}

// `LargeBinaryBuilder` is referenced by tests below (inlining a quick array
// constructor). Re-export so the unused-import lint doesn't fire when the
// helper goes unused outside tests.
#[allow(unused_imports)]
use LargeBinaryBuilder as _;

// =====================================================================
// Comparison ops: eq, neq, lt, lte, gt, gte
//
// Each takes two `decimal_arb` columns and produces a `Boolean` column.
// NULL propagates per SQL three-valued logic (NULL OP X is NULL).
// Comparison ignores declared scale: `decimal_arb("1.0", scale=1)` and
// `decimal_arb("1.000", scale=3)` compare equal because both decode to
// the same BigDecimal.
// =====================================================================

fn invoke_compare<O>(
    args: ScalarFunctionArgs,
    op_name: &'static str,
    cmp_fn: O,
) -> Result<ColumnarValue>
where
    O: Fn(Ordering) -> bool,
{
    if args.args.len() != 2 {
        streamling_user_bail!("{} requires two arguments", op_name);
    }
    if args.arg_fields.len() != 2 {
        streamling_user_bail!("{} requires two input fields", op_name);
    }
    let (_, s1) = require_decimal_arb_field(args.arg_fields[0].as_ref(), op_name)?;
    let (_, s2) = require_decimal_arb_field(args.arg_fields[1].as_ref(), op_name)?;

    let left = downcast_decimal_arb_array(&args.args[0], op_name, "left")?;
    let right = downcast_decimal_arb_array(&args.args[1], op_name, "right")?;
    let len = broadcast_len(left.len(), right.len());

    let mut builder = BooleanBuilder::with_capacity(len);
    for i in 0..len {
        let li = if left.len() == 1 { 0 } else { i };
        let ri = if right.len() == 1 { 0 } else { i };
        match (decode_value(&left, li, s1)?, decode_value(&right, ri, s2)?) {
            (Some(a), Some(b)) => builder.append_value(cmp_fn(a.cmp(&b))),
            _ => builder.append_null(),
        }
    }
    Ok(ColumnarValue::Array(Arc::new(builder.finish())))
}

macro_rules! decimal_arb_cmp_op {
    ($struct_name:ident, $sql_name:literal, $cmp:expr) => {
        #[derive(Debug, PartialEq, Eq, Hash)]
        pub struct $struct_name {
            signature: Signature,
        }

        impl Default for $struct_name {
            fn default() -> Self {
                Self::new()
            }
        }

        impl $struct_name {
            pub fn new() -> Self {
                Self {
                    signature: Signature::one_of(
                        vec![TypeSignature::Exact(vec![
                            DataType::LargeBinary,
                            DataType::LargeBinary,
                        ])],
                        Volatility::Immutable,
                    ),
                }
            }
        }

        impl ScalarUDFImpl for $struct_name {
            fn name(&self) -> &str {
                $sql_name
            }
            fn signature(&self) -> &Signature {
                &self.signature
            }
            fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
                Ok(DataType::Boolean)
            }
            fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
                // Both inputs must be decimal_arb (validated lazily here so
                // mis-routed calls fail at planning time with a clear error).
                for field in args.arg_fields.iter().filter(|f| !bare_large_binary(f)) {
                    require_decimal_arb_field(field, $sql_name)?;
                }
                Ok(Arc::new(arrow_schema::Field::new(
                    self.name(),
                    DataType::Boolean,
                    true,
                )))
            }
            fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
                invoke_compare(args, $sql_name, $cmp)
            }
        }
    };
}

decimal_arb_cmp_op!(DecimalArbEqFunc, "decimal_arb_eq", |o: Ordering| o
    == Ordering::Equal);
decimal_arb_cmp_op!(DecimalArbNeqFunc, "decimal_arb_neq", |o: Ordering| o
    != Ordering::Equal);
decimal_arb_cmp_op!(DecimalArbLtFunc, "decimal_arb_lt", |o: Ordering| o
    == Ordering::Less);
decimal_arb_cmp_op!(DecimalArbLteFunc, "decimal_arb_lte", |o: Ordering| o
    != Ordering::Greater);
decimal_arb_cmp_op!(DecimalArbGtFunc, "decimal_arb_gt", |o: Ordering| o
    == Ordering::Greater);
decimal_arb_cmp_op!(DecimalArbGteFunc, "decimal_arb_gte", |o: Ordering| o
    != Ordering::Less);

/// Convert a `streamling.decimal_arb` column to a `Utf8` column of canonical
/// decimal strings. A list, struct or map of them keeps its shape.
///
/// The function reads the column's declared `scale` from the input Field's
/// extension metadata. Without
/// the metadata the function errors — the caller must thread the metadata
/// through (see `postgres/projection.rs` for the typical wiring).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct DecimalArbToStringFunc {
    signature: Signature,
}

impl Default for DecimalArbToStringFunc {
    fn default() -> Self {
        Self::new()
    }
}

impl DecimalArbToStringFunc {
    pub fn new() -> Self {
        Self {
            // The field-metadata check happens in invoke_with_args because
            // Signature can't introspect metadata.
            signature: Signature::any(1, Volatility::Immutable),
        }
    }

    /// `return_field_from_args` shared with [`DecimalArbToCompactStringFunc`].
    fn utf8_field(name: &str, args: ReturnFieldArgs) -> Result<FieldRef> {
        // Preserve the input column's nullability: converting a non-null
        // decimal_arb yields a non-null string, so a non-nullable source
        // column stays non-nullable (sink schema fidelity).
        let nullable = args.arg_fields.first().is_none_or(|f| f.is_nullable());
        Ok(Arc::new(arrow_schema::Field::new(
            name,
            DataType::Utf8,
            nullable,
        )))
    }

    /// `invoke_with_args` shared with [`DecimalArbToCompactStringFunc`].
    fn render_utf8(
        name: &str,
        args: ScalarFunctionArgs,
        render: fn(&DecimalArbValue) -> String,
    ) -> Result<ColumnarValue> {
        if args.args.is_empty() {
            streamling_user_bail!("{name} requires one argument");
        }
        let input_field = args
            .arg_fields
            .first()
            .ok_or_else(|| streamling_user_err!("{name}: missing input field metadata"))?;
        let (_, scale) = DecimalArbType::precision_scale_from_field(input_field.as_ref())
            .ok_or_else(|| {
                streamling_user_err!(
                    "{name}: input column '{}' is not a streamling.decimal_arb field \
                         (missing extension metadata or wrong storage type)",
                    input_field.name(),
                )
            })?;

        let array = match &args.args[0] {
            ColumnarValue::Array(arr) => arr.clone(),
            ColumnarValue::Scalar(scalar) => scalar.to_array()?,
        };
        let binary = array
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .ok_or_else(|| {
                streamling_user_err!(
                    "{name} expects LargeBinary input (got {:?})",
                    array.data_type()
                )
            })?;

        let mut builder = StringBuilder::with_capacity(binary.len(), binary.value_data().len());
        for i in 0..binary.len() {
            if binary.is_null(i) {
                builder.append_null();
                continue;
            }
            let bytes = binary.value(i);
            let value = DecimalArbValue::from_canonical_bytes_at_scale(bytes, scale)
                .map_err(|e| streamling_user_err!("{name}: failed at row {}: {}", i, e))?;
            builder.append_value(render(&value));
        }

        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

impl ScalarUDFImpl for DecimalArbToStringFunc {
    fn name(&self) -> &str {
        "decimal_arb_to_string"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        match args.arg_fields {
            [field] if type_contains_decimal_arb(field.data_type()) => Ok(Arc::new(
                decimal_arb_leaves_as_text_field(field).with_name(self.name()),
            )),
            _ => DecimalArbToStringFunc::utf8_field(self.name(), args),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        match (args.arg_fields.as_slice(), args.args.as_slice()) {
            ([field], [value]) if type_contains_decimal_arb(field.data_type()) => {
                let array = value.to_array(args.number_rows)?;
                let (_, text) = decimal_arb_leaves_to_text(field, &array, false)?;
                Ok(ColumnarValue::Array(text))
            }
            _ => DecimalArbToStringFunc::render_utf8(
                self.name(),
                args,
                DecimalArbValue::to_canonical_string,
            ),
        }
    }
}

/// [`DecimalArbToStringFunc`] rendering [`DecimalArbValue::to_compact_string`]:
/// the sink-internal projection for `compact_decimals`. Not a SQL function.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct DecimalArbToCompactStringFunc {
    signature: Signature,
}

impl Default for DecimalArbToCompactStringFunc {
    fn default() -> Self {
        Self::new()
    }
}

impl DecimalArbToCompactStringFunc {
    pub fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![TypeSignature::Exact(vec![DataType::LargeBinary])],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for DecimalArbToCompactStringFunc {
    fn name(&self) -> &str {
        "decimal_arb_to_compact_string"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        DecimalArbToStringFunc::utf8_field(self.name(), args)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        DecimalArbToStringFunc::render_utf8(self.name(), args, DecimalArbValue::to_compact_string)
    }
}

// =====================================================================
// Sort-key projection
//
// Bytewise sort on canonical decimal_arb bytes is *wrong* for negatives
// (sign byte 0xFF sorts after 0x00). The `decimal_arb_to_sort_key`
// ScalarUDF exposes the row-encoding helper as a SQL function, so authors
// can write
//
//     SELECT * FROM src ORDER BY decimal_arb_to_sort_key(amount)
//
// to get correct numeric order across signs. Wrapping `ORDER BY col`
// automatically (so authors don't write the function name) requires a
// LogicalPlan OptimizerRule and is documented as a follow-up — without
// the rewrite, plain `ORDER BY decimal_arb_col` will produce incorrect
// order for negatives.
// =====================================================================

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct DecimalArbSortKeyFunc {
    signature: Signature,
}

impl Default for DecimalArbSortKeyFunc {
    fn default() -> Self {
        Self::new()
    }
}

impl DecimalArbSortKeyFunc {
    pub fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![TypeSignature::Exact(vec![DataType::LargeBinary])],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for DecimalArbSortKeyFunc {
    fn name(&self) -> &str {
        "decimal_arb_to_sort_key"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::LargeBinary)
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        require_decimal_arb_field(args.arg_fields[0].as_ref(), self.name())?;
        // Output is plain LargeBinary (no decimal_arb metadata) — it's a
        // sort key, not a numeric value.
        Ok(Arc::new(arrow_schema::Field::new(
            self.name(),
            DataType::LargeBinary,
            true,
        )))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() != 1 {
            streamling_user_bail!("decimal_arb_to_sort_key requires one argument");
        }
        require_decimal_arb_field(args.arg_fields[0].as_ref(), self.name())?;
        let input = downcast_decimal_arb_array(&args.args[0], self.name(), "input")?;
        let mut builder = LargeBinaryBuilder::with_capacity(input.len(), input.value_data().len());
        for i in 0..input.len() {
            if input.is_null(i) {
                builder.append_null();
            } else {
                let key = crate::types::decimal_arb::decimal_arb_to_sort_key(input.value(i));
                builder.append_value(&key);
            }
        }
        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

// =====================================================================
// Cast UDFs
//
// Widening (always lossless):
//   to_decimal_arb_from_string(text, precision, scale) -> decimal_arb(p, s)
//   to_decimal_arb_from_decimal128(value)              -> decimal_arb(p, s)  // (p, s) inherited
//   to_decimal_arb_from_decimal256(value)              -> decimal_arb(p, s)  // (p, s) inherited
//
// Narrowing (half-to-even rounding for excess scale; error on
// out-of-range integer digits):
//   decimal_arb_to_decimal128(value, precision, scale) -> Decimal128(p, s)
//   decimal_arb_to_decimal256(value, precision, scale) -> Decimal256(p, s)
//
// `decimal_arb_to_string` already covers the text direction — no need to
// add a cast for it.
//
// SQL `CAST` / `TRY_CAST` to an integer, float or DECIMAL(p ≤ 76, s) type
// (arrow-cast's rounding rules, see `DecimalArbCastFunc`). Planner-only: the
// analyzer rewrite builds these calls; they are not registered SQL functions.
//   decimal_arb_cast(value, template)     -> type of template
//   decimal_arb_try_cast(value, template) -> type of template, NULL if out of range
// =====================================================================

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ToDecimalArbFromStringFunc {
    signature: Signature,
}

impl Default for ToDecimalArbFromStringFunc {
    fn default() -> Self {
        Self::new()
    }
}

impl ToDecimalArbFromStringFunc {
    pub fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![
                    TypeSignature::Exact(vec![DataType::Utf8, DataType::Int64, DataType::Int64]),
                    // Optional trailing `native_int_kind` literal ('u256' /
                    // 'i256'); see `read_return_field_hint`.
                    TypeSignature::Exact(vec![
                        DataType::Utf8,
                        DataType::Int64,
                        DataType::Int64,
                        DataType::Utf8,
                    ]),
                ],
                Volatility::Immutable,
            ),
        }
    }

    fn read_literal(value: &ColumnarValue, name: &str) -> Result<u32> {
        let v = match value {
            ColumnarValue::Scalar(datafusion::scalar::ScalarValue::Int64(Some(v))) => *v,
            other => {
                return Err(datafusion::error::DataFusionError::from(
                    streamling_user_err!(
                        "to_decimal_arb_from_string: {} must be an Int64 literal (got {:?})",
                        name,
                        other,
                    ),
                ));
            }
        };
        Self::literal_to_u32(v, name)
    }

    /// Narrow a declared `precision`/`scale` literal to `u32` without wrapping.
    ///
    /// `v as u32` silently reduced `4294967396` to `100`, so a nonsensical
    /// declaration planned as a perfectly ordinary `(100, s)` type. Anything
    /// outside `0..=MAX_PRECISION` is rejected here; the builder re-validates
    /// the pair (`scale <= precision`) on construction.
    fn literal_to_u32(v: i64, name: &str) -> Result<u32> {
        if v < 0 {
            return Err(datafusion::error::DataFusionError::from(
                streamling_user_err!(
                    "to_decimal_arb_from_string: {} must be non-negative (got {})",
                    name,
                    v
                ),
            ));
        }
        match u32::try_from(v) {
            Ok(v) if v <= MAX_PRECISION => Ok(v),
            _ => Err(datafusion::error::DataFusionError::from(
                streamling_user_err!(
                    "to_decimal_arb_from_string: {} {} exceeds maximum {}",
                    name,
                    v,
                    MAX_PRECISION
                ),
            )),
        }
    }

    fn read_literal_arg(args: &ScalarFunctionArgs, idx: usize, name: &str) -> Result<u32> {
        Self::read_literal(&args.args[idx], name)
    }

    fn read_return_field_literal(args: &ReturnFieldArgs, idx: usize, name: &str) -> Result<u32> {
        match args.scalar_arguments.get(idx).copied().flatten() {
            Some(datafusion::scalar::ScalarValue::Int64(Some(v))) => Self::literal_to_u32(*v, name),
            _ => Err(datafusion::error::DataFusionError::from(
                streamling_user_err!(
                    "to_decimal_arb_from_string: {} must be a non-negative Int64 literal at planning time",
                    name,
                ),
            )),
        }
    }

    /// The optional trailing `native_int_kind` literal (`'u256'` / `'i256'`),
    /// stamped on the result so a ClickHouse sink stores the column as the
    /// native 256-bit type. The SQL preprocessor adds it when rewriting
    /// `CAST(x AS DECIMAL(77..=78, 0))`, keeping the routing the retired
    /// `to_u256` gave that cast.
    fn read_return_field_hint(
        args: &ReturnFieldArgs,
    ) -> Result<Option<crate::types::decimal_arb::NativeIntKind>> {
        read_native_int_hint_arg(args, 3, "to_decimal_arb_from_string")
    }
}

impl ScalarUDFImpl for ToDecimalArbFromStringFunc {
    fn name(&self) -> &str {
        "to_decimal_arb_from_string"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::LargeBinary)
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let precision = Self::read_return_field_literal(&args, 1, "precision")?;
        let scale = Self::read_return_field_literal(&args, 2, "scale")?;
        let hint = Self::read_return_field_hint(&args)?;
        build_output_field_with_hint(self.name(), precision, scale, hint)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if !(3..=4).contains(&args.args.len()) {
            streamling_user_bail!(
                "to_decimal_arb_from_string requires (text, precision, scale[, native_int_kind])"
            );
        }
        let precision = Self::read_literal_arg(&args, 1, "precision")?;
        let scale = Self::read_literal_arg(&args, 2, "scale")?;

        let array = match &args.args[0] {
            ColumnarValue::Array(arr) => arr.clone(),
            ColumnarValue::Scalar(scalar) => scalar.to_array()?,
        };
        let strings = array
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .ok_or_else(|| {
                datafusion::error::DataFusionError::from(streamling_user_err!(
                    "to_decimal_arb_from_string: text input must be Utf8 (got {:?})",
                    array.data_type()
                ))
            })?;

        let column = args.return_field.name();
        let mut builder =
            DecimalArbArrayBuilder::with_capacity(strings.len(), column, precision, scale)?;
        for i in 0..strings.len() {
            if strings.is_null(i) {
                builder.append_null();
            } else {
                builder.append_str(strings.value(i))?;
            }
        }
        let (raw, _, _) = builder.finish().into_inner();
        Ok(ColumnarValue::Array(Arc::new(raw)))
    }
}

/// `try_to_decimal_arb_from_string(text, precision_lit, scale_lit)` — the
/// non-throwing twin of `to_decimal_arb_from_string`: a value that does not
/// parse as a decimal, or does not fit the declared `(precision, scale)`,
/// becomes NULL instead of failing the query. `TRY_CAST(x AS DECIMAL(p, s))`
/// is rewritten to this; the throwing constructor stays behind plain `CAST`.
/// A malformed *declaration* (non-literal or out-of-range precision/scale)
/// still errors — that is a planning mistake, not a data value.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TryToDecimalArbFromStringFunc {
    signature: Signature,
}

impl Default for TryToDecimalArbFromStringFunc {
    fn default() -> Self {
        Self::new()
    }
}

impl TryToDecimalArbFromStringFunc {
    pub fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![
                    TypeSignature::Exact(vec![DataType::Utf8, DataType::Int64, DataType::Int64]),
                    // Optional trailing `native_int_kind` literal ('u256' /
                    // 'i256'); see `read_return_field_hint`.
                    TypeSignature::Exact(vec![
                        DataType::Utf8,
                        DataType::Int64,
                        DataType::Int64,
                        DataType::Utf8,
                    ]),
                ],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for TryToDecimalArbFromStringFunc {
    fn name(&self) -> &str {
        "try_to_decimal_arb_from_string"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::LargeBinary)
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let precision =
            ToDecimalArbFromStringFunc::read_return_field_literal(&args, 1, "precision")?;
        let scale = ToDecimalArbFromStringFunc::read_return_field_literal(&args, 2, "scale")?;
        let hint = ToDecimalArbFromStringFunc::read_return_field_hint(&args)?;
        // Always nullable: any row may fail to convert.
        build_output_field_with_hint(self.name(), precision, scale, hint)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if !(3..=4).contains(&args.args.len()) {
            streamling_user_bail!(
                "try_to_decimal_arb_from_string requires (text, precision, scale[, native_int_kind])"
            );
        }
        let precision = ToDecimalArbFromStringFunc::read_literal_arg(&args, 1, "precision")?;
        let scale = ToDecimalArbFromStringFunc::read_literal_arg(&args, 2, "scale")?;

        let array = match &args.args[0] {
            ColumnarValue::Array(arr) => arr.clone(),
            ColumnarValue::Scalar(scalar) => scalar.to_array()?,
        };
        let strings = array
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .ok_or_else(|| {
                datafusion::error::DataFusionError::from(streamling_user_err!(
                    "try_to_decimal_arb_from_string: text input must be Utf8 (got {:?})",
                    array.data_type()
                ))
            })?;

        let column = args.return_field.name();
        let mut builder =
            DecimalArbArrayBuilder::with_capacity(strings.len(), column, precision, scale)?;
        for i in 0..strings.len() {
            if strings.is_null(i) {
                builder.append_null();
                continue;
            }
            // Parse and range-check the value; either failure is a NULL row.
            match <DecimalArbValue as std::str::FromStr>::from_str(strings.value(i).trim()) {
                Ok(value) if value.check_fits(precision, scale, column).is_ok() => {
                    builder.append_value(&value)?;
                }
                _ => builder.append_null(),
            }
        }
        let (raw, _, _) = builder.finish().into_inner();
        Ok(ColumnarValue::Array(Arc::new(raw)))
    }
}

/// `legacy_wide_int_to_decimal_arb(col)` — upgrade a retired
/// `streamling.u256` / `streamling.i256` `FixedSizeBinary(32)` column (as the
/// companion plugins still emit) to a hinted `decimal_arb(78, 0)` inside a
/// plan, so sinks that project decimal_arb to text (Postgres) can carry the
/// value instead of writing the raw bytes.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct LegacyWideIntToDecimalArbFunc {
    signature: Signature,
}

impl Default for LegacyWideIntToDecimalArbFunc {
    fn default() -> Self {
        Self::new()
    }
}

impl LegacyWideIntToDecimalArbFunc {
    pub fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![TypeSignature::Exact(vec![DataType::FixedSizeBinary(32)])],
                Volatility::Immutable,
            ),
        }
    }

    fn kind(field: &arrow_schema::Field) -> Result<crate::types::decimal_arb::NativeIntKind> {
        crate::types::decimal_arb_legacy::legacy_wide_int_kind(field).ok_or_else(|| {
            datafusion::error::DataFusionError::from(streamling_user_err!(
                "legacy_wide_int_to_decimal_arb: field '{}' is not a legacy streamling.u256 / \
                 streamling.i256 column",
                field.name(),
            ))
        })
    }
}

impl ScalarUDFImpl for LegacyWideIntToDecimalArbFunc {
    fn name(&self) -> &str {
        "legacy_wide_int_to_decimal_arb"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::LargeBinary)
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let field = args.arg_fields[0].as_ref();
        let kind = Self::kind(field)?;
        let upgraded =
            crate::types::decimal_arb_legacy::legacy_wide_int_as_decimal_arb_field(field, kind)?;
        Ok(Arc::new(upgraded.with_name(self.name())))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() != 1 || args.arg_fields.is_empty() {
            streamling_user_bail!("legacy_wide_int_to_decimal_arb requires one argument");
        }
        let field = args.arg_fields[0].as_ref();
        let kind = Self::kind(field)?;
        let array = match &args.args[0] {
            ColumnarValue::Array(arr) => arr.clone(),
            ColumnarValue::Scalar(scalar) => scalar.to_array_of_size(args.number_rows)?,
        };
        Ok(ColumnarValue::Array(
            crate::types::decimal_arb_legacy::legacy_wide_int_to_decimal_arb(
                array.as_ref(),
                field,
                kind,
            )?,
        ))
    }
}

// ---------- Widening: from_decimal128 / from_decimal256 ----------

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ToDecimalArbFromDecimal128Func {
    signature: Signature,
}

impl Default for ToDecimalArbFromDecimal128Func {
    fn default() -> Self {
        Self::new()
    }
}

impl ToDecimalArbFromDecimal128Func {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

fn input_decimal128_precision_scale(
    field: &arrow_schema::Field,
    op_name: &str,
) -> Result<(u8, i8)> {
    match field.data_type() {
        DataType::Decimal128(p, s) => Ok((*p, *s)),
        other => Err(datafusion::error::DataFusionError::from(
            streamling_user_err!("{}: input must be Decimal128 (got {:?})", op_name, other,),
        )),
    }
}

fn input_decimal256_precision_scale(
    field: &arrow_schema::Field,
    op_name: &str,
) -> Result<(u8, i8)> {
    match field.data_type() {
        DataType::Decimal256(p, s) => Ok((*p, *s)),
        other => Err(datafusion::error::DataFusionError::from(
            streamling_user_err!("{}: input must be Decimal256 (got {:?})", op_name, other,),
        )),
    }
}

fn nonneg_scale(scale: i8, op_name: &str) -> Result<u32> {
    if scale < 0 {
        return Err(datafusion::error::DataFusionError::from(
            streamling_user_err!(
                "{}: input scale must be non-negative for decimal_arb (got {})",
                op_name,
                scale,
            ),
        ));
    }
    Ok(scale as u32)
}

impl ScalarUDFImpl for ToDecimalArbFromDecimal128Func {
    fn name(&self) -> &str {
        "to_decimal_arb_from_decimal128"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if arg_types.len() != 1 {
            streamling_user_bail!("to_decimal_arb_from_decimal128 requires one argument");
        }
        match &arg_types[0] {
            DataType::Decimal128(_, _) => Ok(arg_types.to_vec()),
            other => Err(datafusion::error::DataFusionError::from(
                streamling_user_err!(
                    "to_decimal_arb_from_decimal128 requires Decimal128 input (got {:?})",
                    other,
                ),
            )),
        }
    }
    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::LargeBinary)
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let (p, s) = input_decimal128_precision_scale(args.arg_fields[0].as_ref(), self.name())?;
        let s = nonneg_scale(s, self.name())?;
        build_output_field(self.name(), p as u32, s)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() != 1 {
            streamling_user_bail!("to_decimal_arb_from_decimal128 requires one argument");
        }
        let (p, s) = input_decimal128_precision_scale(args.arg_fields[0].as_ref(), self.name())?;
        let s = nonneg_scale(s, self.name())?;
        let array = match &args.args[0] {
            ColumnarValue::Array(arr) => arr.clone(),
            ColumnarValue::Scalar(scalar) => scalar.to_array()?,
        };
        let dec = array
            .as_any()
            .downcast_ref::<arrow::array::Decimal128Array>()
            .ok_or_else(|| {
                datafusion::error::DataFusionError::from(streamling_user_err!(
                    "to_decimal_arb_from_decimal128: expected Decimal128Array (got {:?})",
                    array.data_type()
                ))
            })?;
        let column = args.return_field.name();
        let out = crate::types::decimal_arb::DecimalArbArray::from_decimal128(
            dec, s as i8, p as u32, s, column,
        )?;
        let (raw, _, _) = out.into_inner();
        Ok(ColumnarValue::Array(Arc::new(raw)))
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ToDecimalArbFromDecimal256Func {
    signature: Signature,
}

impl Default for ToDecimalArbFromDecimal256Func {
    fn default() -> Self {
        Self::new()
    }
}

impl ToDecimalArbFromDecimal256Func {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for ToDecimalArbFromDecimal256Func {
    fn name(&self) -> &str {
        "to_decimal_arb_from_decimal256"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if arg_types.len() != 1 {
            streamling_user_bail!("to_decimal_arb_from_decimal256 requires one argument");
        }
        match &arg_types[0] {
            DataType::Decimal256(_, _) => Ok(arg_types.to_vec()),
            other => Err(datafusion::error::DataFusionError::from(
                streamling_user_err!(
                    "to_decimal_arb_from_decimal256 requires Decimal256 input (got {:?})",
                    other,
                ),
            )),
        }
    }
    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::LargeBinary)
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let (p, s) = input_decimal256_precision_scale(args.arg_fields[0].as_ref(), self.name())?;
        let s = nonneg_scale(s, self.name())?;
        build_output_field(self.name(), p as u32, s)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() != 1 {
            streamling_user_bail!("to_decimal_arb_from_decimal256 requires one argument");
        }
        let (p, s) = input_decimal256_precision_scale(args.arg_fields[0].as_ref(), self.name())?;
        let s = nonneg_scale(s, self.name())?;
        let array = match &args.args[0] {
            ColumnarValue::Array(arr) => arr.clone(),
            ColumnarValue::Scalar(scalar) => scalar.to_array()?,
        };
        let dec = array
            .as_any()
            .downcast_ref::<arrow::array::Decimal256Array>()
            .ok_or_else(|| {
                datafusion::error::DataFusionError::from(streamling_user_err!(
                    "to_decimal_arb_from_decimal256: expected Decimal256Array (got {:?})",
                    array.data_type()
                ))
            })?;
        let column = args.return_field.name();
        let out = crate::types::decimal_arb::DecimalArbArray::from_decimal256(
            dec, s as i8, p as u32, s, column,
        )?;
        let (raw, _, _) = out.into_inner();
        Ok(ColumnarValue::Array(Arc::new(raw)))
    }
}

// ---------- Widening: from_int (Int8/16/32/64/UInt8/16/32/64) ----------

/// `to_decimal_arb_from_int(value, precision_lit, scale_lit)` — converts
/// any signed/unsigned integer column into `decimal_arb(p, s)`. Lossless
/// when the value's magnitude fits the declared precision (an error is
/// raised otherwise). The integer is treated as having scale 0; declared `scale`
/// just becomes the column's storage scale (the value is padded
/// internally on encoding).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ToDecimalArbFromIntFunc {
    signature: Signature,
}

impl Default for ToDecimalArbFromIntFunc {
    fn default() -> Self {
        Self::new()
    }
}

impl ToDecimalArbFromIntFunc {
    pub fn new() -> Self {
        let int_kinds = [
            DataType::Int8,
            DataType::Int16,
            DataType::Int32,
            DataType::Int64,
            DataType::UInt8,
            DataType::UInt16,
            DataType::UInt32,
            DataType::UInt64,
        ];
        Self {
            signature: Signature::one_of(
                int_kinds
                    .into_iter()
                    .map(|t| TypeSignature::Exact(vec![t, DataType::Int64, DataType::Int64]))
                    .collect(),
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for ToDecimalArbFromIntFunc {
    fn name(&self) -> &str {
        "to_decimal_arb_from_int"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::LargeBinary)
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let precision = ToDecimalArbFromStringFunc::read_return_field_literal(
            &args,
            1,
            "to_decimal_arb_from_int",
        )?;
        let scale = ToDecimalArbFromStringFunc::read_return_field_literal(
            &args,
            2,
            "to_decimal_arb_from_int",
        )?;
        build_output_field(self.name(), precision, scale)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() != 3 {
            streamling_user_bail!("to_decimal_arb_from_int requires (value, precision, scale)");
        }
        let precision = ToDecimalArbFromStringFunc::read_literal_arg(&args, 1, "precision")?;
        let scale = ToDecimalArbFromStringFunc::read_literal_arg(&args, 2, "scale")?;

        let array = match &args.args[0] {
            ColumnarValue::Array(arr) => arr.clone(),
            ColumnarValue::Scalar(scalar) => scalar.to_array()?,
        };
        let column = args.return_field.name();
        let mut builder =
            DecimalArbArrayBuilder::with_capacity(array.len(), column, precision, scale)?;

        let push_i128 = |builder: &mut DecimalArbArrayBuilder, v: i128| -> Result<()> {
            let value = DecimalArbValue::from_bigint_and_scale(num_bigint::BigInt::from(v), 0);
            builder
                .append_value(&value)
                .map_err(datafusion::error::DataFusionError::from)
        };

        macro_rules! push_int_array {
            ($arr_ty:ty, $cast:expr) => {{
                let arr = array.as_any().downcast_ref::<$arr_ty>().ok_or_else(|| {
                    datafusion::error::DataFusionError::from(streamling_user_err!(
                        "to_decimal_arb_from_int: expected {} input (got {:?})",
                        stringify!($arr_ty),
                        array.data_type()
                    ))
                })?;
                for i in 0..arr.len() {
                    if arr.is_null(i) {
                        builder.append_null();
                    } else {
                        push_i128(&mut builder, $cast(arr.value(i)))?;
                    }
                }
            }};
        }

        match array.data_type() {
            DataType::Int8 => push_int_array!(arrow::array::Int8Array, |v: i8| v as i128),
            DataType::Int16 => push_int_array!(arrow::array::Int16Array, |v: i16| v as i128),
            DataType::Int32 => push_int_array!(arrow::array::Int32Array, |v: i32| v as i128),
            DataType::Int64 => push_int_array!(arrow::array::Int64Array, |v: i64| v as i128),
            DataType::UInt8 => push_int_array!(arrow::array::UInt8Array, |v: u8| v as i128),
            DataType::UInt16 => push_int_array!(arrow::array::UInt16Array, |v: u16| v as i128),
            DataType::UInt32 => push_int_array!(arrow::array::UInt32Array, |v: u32| v as i128),
            DataType::UInt64 => push_int_array!(arrow::array::UInt64Array, |v: u64| v as i128),
            other => {
                streamling_user_bail!(
                    "to_decimal_arb_from_int: unsupported input type {:?}",
                    other
                );
            }
        };

        let (raw, _, _) = builder.finish().into_inner();
        Ok(ColumnarValue::Array(Arc::new(raw)))
    }
}

// ---------- Metadata stamping: with_meta (CASE/COALESCE output) ----------

/// `decimal_arb_with_meta(value, precision_lit, scale_lit[, native_int_kind])`
/// — passes the `LargeBinary` value through UNCHANGED but stamps the result
/// field with decimal_arb `(precision, scale)` metadata, plus the optional
/// `'u256'` / `'i256'` hint for an integer-shaped result.
///
/// DataFusion derives a `CASE`/`COALESCE` output field as bare `LargeBinary`,
/// dropping the decimal_arb extension metadata (F2); a downstream sink then
/// treats the column as raw BYTEA instead of `NUMERIC(p, s)` (Postgres) or
/// renders hex (JSON). The metadata-propagation rewrite wraps such an
/// expression in this UDF to restore the metadata. The value bytes are already
/// canonical decimal_arb at `scale` (the rewrite only fires when all decimal_arb
/// branches share the same scale), so no re-encoding is needed.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct DecimalArbWithMetaFunc {
    signature: Signature,
}

impl Default for DecimalArbWithMetaFunc {
    fn default() -> Self {
        Self::new()
    }
}

impl DecimalArbWithMetaFunc {
    pub fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![
                    TypeSignature::Exact(vec![
                        DataType::LargeBinary,
                        DataType::Int64,
                        DataType::Int64,
                    ]),
                    TypeSignature::Exact(vec![
                        DataType::LargeBinary,
                        DataType::Int64,
                        DataType::Int64,
                        DataType::Utf8,
                    ]),
                ],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for DecimalArbWithMetaFunc {
    fn name(&self) -> &str {
        "decimal_arb_with_meta"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::LargeBinary)
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let precision = ToDecimalArbFromStringFunc::read_return_field_literal(
            &args,
            1,
            "decimal_arb_with_meta",
        )?;
        let scale = ToDecimalArbFromStringFunc::read_return_field_literal(
            &args,
            2,
            "decimal_arb_with_meta",
        )?;
        // Preserve the input's nullability (CASE/COALESCE may be nullable).
        let nullable = args.arg_fields[0].is_nullable();
        // The branches' agreed native_int_kind, passed by the rewrite as a
        // literal because the CASE/COALESCE field being relabelled has none.
        let hint = read_native_int_hint_arg(&args, 3, self.name())?;
        decimal_arb_field_with_hint(self.name(), precision, scale, nullable, hint)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        // Passthrough — the value is already decimal_arb canonical bytes.
        match &args.args[0] {
            ColumnarValue::Array(arr) => Ok(ColumnarValue::Array(arr.clone())),
            ColumnarValue::Scalar(scalar) => Ok(ColumnarValue::Array(scalar.to_array()?)),
        }
    }
}

// ---------- Value-preserving rescale: decimal_arb_rescale ----------

/// `decimal_arb_rescale(value, precision_lit, scale_lit)` — re-encode a
/// decimal_arb column at a different `(precision, scale)` **without changing
/// its numeric value**.
///
/// This is the counterpart `decimal_arb_with_meta` deliberately is not: that
/// function only relabels the field, so it is correct only when the bytes
/// already sit at the target scale. Here every row is decoded at the *input*
/// field's scale and rebuilt at the target. Widening the scale is exact; a
/// value that would not fit the target — too many integer digits, or more
/// significant fractional digits than the target scale — is rejected by
/// `check_fits` instead of being rounded.
///
/// The planner uses it to bring the branches of CASE / COALESCE / GREATEST /
/// LEAST / `array_min` / `array_max` to one common scale before stamping a
/// single `(precision, scale)` on the result.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct DecimalArbRescaleFunc {
    signature: Signature,
}

impl Default for DecimalArbRescaleFunc {
    fn default() -> Self {
        Self::new()
    }
}

impl DecimalArbRescaleFunc {
    pub fn new() -> Self {
        Self {
            // `coerce_types` admits a decimal_arb leaf or a list of them; the
            // field-metadata check happens where the field is available.
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

/// The element field of a `List` / `LargeList` / `FixedSizeList` type.
fn list_element_field(data_type: &DataType) -> Option<&FieldRef> {
    match data_type {
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => Some(f),
        _ => None,
    }
}

/// `data_type` with its list element field replaced (same list kind).
fn with_list_element(data_type: &DataType, element: FieldRef) -> DataType {
    match data_type {
        DataType::List(_) => DataType::List(element),
        DataType::LargeList(_) => DataType::LargeList(element),
        DataType::FixedSizeList(_, n) => DataType::FixedSizeList(element, *n),
        other => other.clone(),
    }
}

/// Rebuild a list array around new element values (same offsets and nulls).
fn rebuild_list(
    array: &ArrayRef,
    element: FieldRef,
    values: ArrayRef,
    op_name: &str,
) -> Result<ArrayRef> {
    use arrow::array::{FixedSizeListArray, LargeListArray, ListArray};
    let downcast_err = |what: &str| {
        datafusion::error::DataFusionError::from(streamling_user_err!(
            "{}: expected {} (got {:?})",
            op_name,
            what,
            array.data_type()
        ))
    };
    Ok(match array.data_type() {
        DataType::List(_) => {
            let la = array
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| downcast_err("ListArray"))?;
            Arc::new(ListArray::new(
                element,
                la.offsets().clone(),
                values,
                la.nulls().cloned(),
            ))
        }
        DataType::LargeList(_) => {
            let la = array
                .as_any()
                .downcast_ref::<LargeListArray>()
                .ok_or_else(|| downcast_err("LargeListArray"))?;
            Arc::new(LargeListArray::new(
                element,
                la.offsets().clone(),
                values,
                la.nulls().cloned(),
            ))
        }
        DataType::FixedSizeList(_, n) => {
            let fa = array
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .ok_or_else(|| downcast_err("FixedSizeListArray"))?;
            Arc::new(FixedSizeListArray::try_new_with_length(
                element,
                *n,
                values,
                fa.nulls().cloned(),
                fa.len(),
            )?)
        }
        _ => return Err(downcast_err("a list array")),
    })
}

/// Re-encode every value of a decimal_arb `LargeBinaryArray` from
/// `source_scale` to `(precision, scale)`, validating that it fits.
fn rescale_values(
    input: &LargeBinaryArray,
    source_scale: u32,
    column: &str,
    precision: u32,
    scale: u32,
) -> Result<LargeBinaryArray> {
    let mut builder = DecimalArbArrayBuilder::with_capacity(input.len(), column, precision, scale)?;
    for i in 0..input.len() {
        match decode_value(input, i, source_scale)? {
            Some(value) => builder.append_value(&value)?,
            None => builder.append_null(),
        }
    }
    let (raw, _, _) = builder.finish().into_inner();
    Ok(raw)
}

impl ScalarUDFImpl for DecimalArbRescaleFunc {
    fn name(&self) -> &str {
        "decimal_arb_rescale"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let leaf_ok = |dt: &DataType| matches!(dt, DataType::LargeBinary);
        match arg_types {
            [value, _, _]
                if leaf_ok(value)
                    || list_element_field(value).is_some_and(|f| leaf_ok(f.data_type())) =>
            {
                Ok(vec![value.clone(), DataType::Int64, DataType::Int64])
            }
            _ => Err(datafusion::error::DataFusionError::from(
                streamling_user_err!(
                    "decimal_arb_rescale expects (decimal_arb value or list, precision, scale), got {:?}",
                    arg_types
                ),
            )),
        }
    }
    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        Ok(arg_types[0].clone())
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let precision =
            ToDecimalArbFromStringFunc::read_return_field_literal(&args, 1, self.name())?;
        let scale = ToDecimalArbFromStringFunc::read_return_field_literal(&args, 2, self.name())?;
        let input = &args.arg_fields[0];
        // A list of decimal_arb: the elements are re-encoded, the list keeps
        // its shape.
        if let Some(element) = list_element_field(input.data_type()) {
            require_decimal_arb_field(element.as_ref(), self.name())?;
            let element = decimal_arb_field_with_hint(
                element.name(),
                precision,
                scale,
                element.is_nullable(),
                DecimalArbType::native_int_kind_from_field(element.as_ref()),
            )?;
            return Ok(Arc::new(
                arrow_schema::Field::new(
                    self.name(),
                    with_list_element(input.data_type(), element),
                    input.is_nullable(),
                )
                .with_metadata(input.metadata().clone()),
            ));
        }
        // A value re-encoded at another integer precision (a UNION branch
        // widened to the common one) is still the native integer it was.
        decimal_arb_field_with_hint(
            self.name(),
            precision,
            scale,
            input.is_nullable(),
            DecimalArbType::native_int_kind_from_field(input.as_ref()),
        )
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() != 3 || args.arg_fields.is_empty() {
            streamling_user_bail!("decimal_arb_rescale requires (value, precision, scale)");
        }
        let precision = ToDecimalArbFromStringFunc::read_literal_arg(&args, 1, "precision")?;
        let scale = ToDecimalArbFromStringFunc::read_literal_arg(&args, 2, "scale")?;
        let input_field = args.arg_fields[0].as_ref();

        if let Some(source_element) = list_element_field(input_field.data_type()) {
            let (_, source_scale) =
                require_decimal_arb_field(source_element.as_ref(), self.name())?;
            let array = match &args.args[0] {
                ColumnarValue::Array(arr) => arr.clone(),
                ColumnarValue::Scalar(scalar) => scalar.to_array_of_size(args.number_rows)?,
            };
            let values = list_values(&array, self.name())?;
            let values = values
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .ok_or_else(|| {
                    datafusion::error::DataFusionError::from(streamling_user_err!(
                        "decimal_arb_rescale expects LargeBinary list elements (got {:?})",
                        values.data_type()
                    ))
                })?;
            let rescaled = rescale_values(values, source_scale, self.name(), precision, scale)?;
            let element = list_element_field(args.return_field.data_type())
                .cloned()
                .ok_or_else(|| {
                    datafusion::error::DataFusionError::from(streamling_user_err!(
                        "decimal_arb_rescale: return field is not a list"
                    ))
                })?;
            return Ok(ColumnarValue::Array(rebuild_list(
                &array,
                element,
                Arc::new(rescaled),
                self.name(),
            )?));
        }

        let (_, source_scale) = require_decimal_arb_field(input_field, self.name())?;
        let input = downcast_decimal_arb_array(&args.args[0], self.name(), "value")?;
        let raw = rescale_values(
            &input,
            source_scale,
            args.return_field.name(),
            precision,
            scale,
        )?;
        Ok(ColumnarValue::Array(Arc::new(raw)))
    }
}

/// The flattened element values of a list array of any offset width.
fn list_values(array: &ArrayRef, op_name: &str) -> Result<ArrayRef> {
    use arrow::array::{FixedSizeListArray, LargeListArray, ListArray};
    let values = match array.data_type() {
        DataType::List(_) => array
            .as_any()
            .downcast_ref::<ListArray>()
            .map(|a| a.values().clone()),
        DataType::LargeList(_) => array
            .as_any()
            .downcast_ref::<LargeListArray>()
            .map(|a| a.values().clone()),
        DataType::FixedSizeList(_, _) => array
            .as_any()
            .downcast_ref::<FixedSizeListArray>()
            .map(|a| a.values().clone()),
        _ => None,
    };
    values.ok_or_else(|| {
        datafusion::error::DataFusionError::from(streamling_user_err!(
            "{}: expected a list array (got {:?})",
            op_name,
            array.data_type()
        ))
    })
}

/// `(start, end)` value ranges of each list row, for any list layout.
fn list_ranges(array: &ArrayRef, op_name: &str) -> Result<Vec<Option<(usize, usize)>>> {
    use arrow::array::{FixedSizeListArray, LargeListArray, ListArray};
    let mut ranges = Vec::with_capacity(array.len());
    match array.data_type() {
        DataType::List(_) => {
            let la = array.as_any().downcast_ref::<ListArray>().unwrap();
            for i in 0..la.len() {
                ranges.push((!la.is_null(i)).then(|| {
                    let o = la.value_offsets();
                    (o[i] as usize, o[i + 1] as usize)
                }));
            }
        }
        DataType::LargeList(_) => {
            let la = array.as_any().downcast_ref::<LargeListArray>().unwrap();
            for i in 0..la.len() {
                ranges.push((!la.is_null(i)).then(|| {
                    let o = la.value_offsets();
                    (o[i] as usize, o[i + 1] as usize)
                }));
            }
        }
        DataType::FixedSizeList(_, n) => {
            let fa = array.as_any().downcast_ref::<FixedSizeListArray>().unwrap();
            let n = *n as usize;
            for i in 0..fa.len() {
                ranges.push((!fa.is_null(i)).then(|| {
                    let start = fa.value_offset(i) as usize;
                    (start, start + n)
                }));
            }
        }
        other => streamling_user_bail!("{}: expected a list array (got {:?})", op_name, other),
    }
    Ok(ranges)
}

// ---------- Variadic extremes: decimal_arb_greatest / decimal_arb_least ----------

/// Which end of the numeric order an extreme function keeps.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ExtremeKind {
    Greatest,
    Least,
}

impl ExtremeKind {
    fn keep(self, candidate: &DecimalArbValue, current: &DecimalArbValue) -> bool {
        match self {
            ExtremeKind::Greatest => candidate > current,
            ExtremeKind::Least => candidate < current,
        }
    }
}

/// Common `(precision, scale)` for a set of decimal_arb fields: the widest
/// scale present, with enough integer digits for every member.
///
/// A plan error, not a clamp, when that needs more than `MAX_PRECISION`
/// digits: a clamped target admits fewer integer digits than one member
/// declares, and the rescale that follows would then reject individual rows
/// deep in execution for values each member represents fine.
pub(crate) fn common_precision_scale(metas: &[(u32, u32)]) -> Result<(u32, u32)> {
    let s_out = metas.iter().map(|(_, s)| *s).max().unwrap_or(0);
    let int_max = metas
        .iter()
        .map(|(p, s)| p.saturating_sub(*s))
        .max()
        .unwrap_or(0);
    let precision = int_max
        .checked_add(s_out)
        .filter(|p| *p <= MAX_PRECISION)
        .ok_or_else(|| {
            datafusion::error::DataFusionError::Plan(format!(
                "decimal_arb: unifying columns declared as {} needs precision {} ({} integer \
                 digits + scale {}), above the maximum {}; narrow one of them first",
                metas
                    .iter()
                    .map(|(p, s)| format!("({p}, {s})"))
                    .collect::<Vec<_>>()
                    .join(", "),
                u64::from(int_max) + u64::from(s_out),
                int_max,
                s_out,
                MAX_PRECISION,
            ))
        })?;
    Ok((precision.max(1), s_out))
}

/// `decimal_arb_greatest(a, b, …)` / `decimal_arb_least(a, b, …)` — the
/// numerically largest / smallest non-NULL argument, NULL only when every
/// argument is NULL (SQL `GREATEST` / `LEAST` semantics).
///
/// DataFusion's builtins pick their winner on the physical `LargeBinary`, where
/// sign/magnitude bytes put every negative above every positive and the same
/// number at two scales has two encodings. Arguments may sit at different
/// scales; each is decoded at its own and the result is encoded once, at the
/// common `(precision, scale)`, so every argument is evaluated exactly once.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct DecimalArbExtremeFunc {
    kind: ExtremeKind,
    signature: Signature,
}

impl DecimalArbExtremeFunc {
    pub fn new(kind: ExtremeKind) -> Self {
        Self {
            kind,
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
    pub fn greatest() -> Self {
        Self::new(ExtremeKind::Greatest)
    }
    pub fn least() -> Self {
        Self::new(ExtremeKind::Least)
    }

    fn output_precision_scale(&self, arg_fields: &[FieldRef]) -> Result<(u32, u32)> {
        let metas = arg_fields
            .iter()
            .map(|f| require_decimal_arb_field(f.as_ref(), self.name()))
            .collect::<Result<Vec<_>>>()?;
        common_precision_scale(&metas)
    }
}

impl ScalarUDFImpl for DecimalArbExtremeFunc {
    fn name(&self) -> &str {
        match self.kind {
            ExtremeKind::Greatest => "decimal_arb_greatest",
            ExtremeKind::Least => "decimal_arb_least",
        }
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if arg_types.is_empty() || arg_types.iter().any(|t| *t != DataType::LargeBinary) {
            return Err(datafusion::error::DataFusionError::from(
                streamling_user_err!(
                    "{} expects one or more decimal_arb arguments, got {:?}",
                    self.name(),
                    arg_types
                ),
            ));
        }
        Ok(arg_types.to_vec())
    }
    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::LargeBinary)
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let (p, s) = self.output_precision_scale(args.arg_fields)?;
        // NULL only when every argument can be NULL.
        let nullable = args.arg_fields.iter().all(|f| f.is_nullable());
        // The winner is one of the inputs, so it is whatever native integer
        // they agree on.
        let hint = agreed_native_int_kind(args.arg_fields.iter().map(|f| f.as_ref()));
        decimal_arb_field_with_hint(self.name(), p, s, nullable, hint)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.is_empty() {
            streamling_user_bail!("{} requires at least one argument", self.name());
        }
        let (precision, scale) = DecimalArbType::precision_scale_from_field(&args.return_field)
            .map(Ok)
            .unwrap_or_else(|| self.output_precision_scale(&args.arg_fields))?;
        let mut columns = Vec::with_capacity(args.args.len());
        for (cv, field) in args.args.iter().zip(&args.arg_fields) {
            let (_, s) = require_decimal_arb_field(field.as_ref(), self.name())?;
            let array = match cv {
                ColumnarValue::Array(arr) => arr.clone(),
                ColumnarValue::Scalar(scalar) => scalar.to_array_of_size(args.number_rows)?,
            };
            let array = array
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .cloned()
                .ok_or_else(|| {
                    datafusion::error::DataFusionError::from(streamling_user_err!(
                        "{} expects LargeBinary arguments (got {:?})",
                        self.name(),
                        array.data_type()
                    ))
                })?;
            columns.push((array, s));
        }
        let mut builder = DecimalArbArrayBuilder::with_capacity(
            args.number_rows,
            args.return_field.name(),
            precision,
            scale,
        )?;
        for row in 0..args.number_rows {
            let mut current: Option<DecimalArbValue> = None;
            for (array, s) in &columns {
                if let Some(value) = decode_value(array, row, *s)? {
                    let keep = current.as_ref().is_none_or(|c| self.kind.keep(&value, c));
                    if keep {
                        current = Some(value);
                    }
                }
            }
            match current {
                Some(value) => builder.append_value(&value)?,
                None => builder.append_null(),
            }
        }
        let (raw, _, _) = builder.finish().into_inner();
        Ok(ColumnarValue::Array(Arc::new(raw)))
    }
}

// ---------- List helpers: decimal_arb_array_min / max / sort ----------

/// `decimal_arb_array_min(list)` / `decimal_arb_array_max(list)` — the
/// numerically smallest / largest non-NULL element of each list of
/// decimal_arb, NULL for an empty, NULL or all-NULL list. The result carries
/// the element's `(precision, scale)`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct DecimalArbArrayExtremeFunc {
    kind: ExtremeKind,
    signature: Signature,
}

impl DecimalArbArrayExtremeFunc {
    pub fn new(kind: ExtremeKind) -> Self {
        Self {
            kind,
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
    pub fn min() -> Self {
        Self::new(ExtremeKind::Least)
    }
    pub fn max() -> Self {
        Self::new(ExtremeKind::Greatest)
    }
}

impl ScalarUDFImpl for DecimalArbArrayExtremeFunc {
    fn name(&self) -> &str {
        match self.kind {
            ExtremeKind::Greatest => "decimal_arb_array_max",
            ExtremeKind::Least => "decimal_arb_array_min",
        }
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        match arg_types {
            [list]
                if list_element_field(list)
                    .is_some_and(|f| f.data_type() == &DataType::LargeBinary) =>
            {
                Ok(arg_types.to_vec())
            }
            _ => Err(datafusion::error::DataFusionError::from(
                streamling_user_err!(
                    "{} expects one list of decimal_arb, got {:?}",
                    self.name(),
                    arg_types
                ),
            )),
        }
    }
    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::LargeBinary)
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let element = list_element_field(args.arg_fields[0].data_type()).ok_or_else(|| {
            datafusion::error::DataFusionError::from(streamling_user_err!(
                "{} expects a list argument",
                self.name()
            ))
        })?;
        let (p, s) = require_decimal_arb_field(element.as_ref(), self.name())?;
        build_output_field_with_hint(
            self.name(),
            p,
            s,
            DecimalArbType::native_int_kind_from_field(element.as_ref()),
        )
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let element = list_element_field(args.arg_fields[0].data_type()).ok_or_else(|| {
            datafusion::error::DataFusionError::from(streamling_user_err!(
                "{} expects a list argument",
                self.name()
            ))
        })?;
        let (precision, scale) = require_decimal_arb_field(element.as_ref(), self.name())?;
        let array = match &args.args[0] {
            ColumnarValue::Array(arr) => arr.clone(),
            ColumnarValue::Scalar(scalar) => scalar.to_array_of_size(args.number_rows)?,
        };
        let values = list_values(&array, self.name())?;
        let values = values
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .ok_or_else(|| {
                datafusion::error::DataFusionError::from(streamling_user_err!(
                    "{} expects LargeBinary list elements (got {:?})",
                    self.name(),
                    values.data_type()
                ))
            })?;
        let mut builder = DecimalArbArrayBuilder::with_capacity(
            array.len(),
            args.return_field.name(),
            precision,
            scale,
        )?;
        for range in list_ranges(&array, self.name())? {
            let mut current: Option<DecimalArbValue> = None;
            if let Some((start, end)) = range {
                for i in start..end {
                    if let Some(value) = decode_value(values, i, scale)? {
                        let keep = current.as_ref().is_none_or(|c| self.kind.keep(&value, c));
                        if keep {
                            current = Some(value);
                        }
                    }
                }
            }
            match current {
                Some(value) => builder.append_value(&value)?,
                None => builder.append_null(),
            }
        }
        let (raw, _, _) = builder.finish().into_inner();
        Ok(ColumnarValue::Array(Arc::new(raw)))
    }
}

/// `decimal_arb_array_sort(list [, order [, nulls]])` — each list of
/// decimal_arb sorted in numeric order. `order` is `'ASC'` (default) or
/// `'DESC'`, `nulls` is `'NULLS FIRST'` (default) or `'NULLS LAST'`, matching
/// DataFusion's `array_sort`, whose bytewise order this replaces. Elements are
/// moved, never re-encoded, so the list keeps its element type.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct DecimalArbArraySortFunc {
    signature: Signature,
}

impl Default for DecimalArbArraySortFunc {
    fn default() -> Self {
        Self::new()
    }
}

impl DecimalArbArraySortFunc {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }

    fn option_text(cv: &ColumnarValue, what: &str) -> Result<Option<String>> {
        match cv {
            ColumnarValue::Scalar(datafusion::scalar::ScalarValue::Utf8(v))
            | ColumnarValue::Scalar(datafusion::scalar::ScalarValue::LargeUtf8(v))
            | ColumnarValue::Scalar(datafusion::scalar::ScalarValue::Utf8View(v)) => Ok(v.clone()),
            other => Err(datafusion::error::DataFusionError::from(
                streamling_user_err!(
                    "decimal_arb_array_sort: {} must be a string literal (got {:?})",
                    what,
                    other
                ),
            )),
        }
    }
}

impl ScalarUDFImpl for DecimalArbArraySortFunc {
    fn name(&self) -> &str {
        "decimal_arb_array_sort"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let list_ok = arg_types.first().is_some_and(|list| {
            matches!(list, DataType::List(_) | DataType::LargeList(_))
                && list_element_field(list).is_some_and(|f| f.data_type() == &DataType::LargeBinary)
        });
        if !list_ok || arg_types.len() > 3 {
            return Err(datafusion::error::DataFusionError::from(
                streamling_user_err!(
                    "decimal_arb_array_sort expects (list of decimal_arb [, order [, nulls]]), got {:?}",
                    arg_types
                ),
            ));
        }
        let mut out = vec![arg_types[0].clone()];
        out.extend(arg_types[1..].iter().map(|_| DataType::Utf8));
        Ok(out)
    }
    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        Ok(arg_types[0].clone())
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let input = &args.arg_fields[0];
        let element = list_element_field(input.data_type()).ok_or_else(|| {
            datafusion::error::DataFusionError::from(streamling_user_err!(
                "decimal_arb_array_sort expects a list argument"
            ))
        })?;
        require_decimal_arb_field(element.as_ref(), self.name())?;
        Ok(Arc::new(
            arrow_schema::Field::new(self.name(), input.data_type().clone(), input.is_nullable())
                .with_metadata(input.metadata().clone()),
        ))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        use arrow::array::UInt32Array;
        use arrow::compute::take;

        let element = list_element_field(args.arg_fields[0].data_type())
            .cloned()
            .ok_or_else(|| {
                datafusion::error::DataFusionError::from(streamling_user_err!(
                    "decimal_arb_array_sort expects a list argument"
                ))
            })?;
        let (_, scale) = require_decimal_arb_field(element.as_ref(), self.name())?;
        let descending = match args.args.get(1).map(|a| Self::option_text(a, "order")) {
            None => false,
            Some(text) => match text?.as_deref().map(str::to_ascii_uppercase).as_deref() {
                None => {
                    // A NULL option makes the whole result NULL, as array_sort does.
                    return Ok(ColumnarValue::Scalar(
                        datafusion::scalar::ScalarValue::try_new_null(
                            args.return_field.data_type(),
                        )?,
                    ));
                }
                Some("ASC") => false,
                Some("DESC") => true,
                Some(other) => streamling_user_bail!(
                    "decimal_arb_array_sort: order must be 'ASC' or 'DESC' (got '{}')",
                    other
                ),
            },
        };
        let nulls_first = match args.args.get(2).map(|a| Self::option_text(a, "nulls")) {
            None => true,
            Some(text) => match text?.as_deref().map(str::to_ascii_uppercase).as_deref() {
                None => {
                    return Ok(ColumnarValue::Scalar(
                        datafusion::scalar::ScalarValue::try_new_null(
                            args.return_field.data_type(),
                        )?,
                    ));
                }
                Some("NULLS FIRST") => true,
                Some("NULLS LAST") => false,
                Some(other) => streamling_user_bail!(
                    "decimal_arb_array_sort: nulls must be 'NULLS FIRST' or 'NULLS LAST' (got '{}')",
                    other
                ),
            },
        };

        let array = match &args.args[0] {
            ColumnarValue::Array(arr) => arr.clone(),
            ColumnarValue::Scalar(scalar) => scalar.to_array_of_size(args.number_rows)?,
        };
        let values = list_values(&array, self.name())?;
        let binary = values
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .ok_or_else(|| {
                datafusion::error::DataFusionError::from(streamling_user_err!(
                    "decimal_arb_array_sort expects LargeBinary list elements (got {:?})",
                    values.data_type()
                ))
            })?;
        // Permute the element indices per row; the bytes themselves move
        // untouched through `take`.
        let mut order: Vec<u32> = Vec::with_capacity(binary.len());
        for range in list_ranges(&array, self.name())? {
            let Some((start, end)) = range else { continue };
            let mut decoded = Vec::with_capacity(end - start);
            for i in start..end {
                decoded.push((i as u32, decode_value(binary, i, scale)?));
            }
            decoded.sort_by(|(_, a), (_, b)| match (a, b) {
                (None, None) => Ordering::Equal,
                (None, Some(_)) => {
                    if nulls_first {
                        Ordering::Less
                    } else {
                        Ordering::Greater
                    }
                }
                (Some(_), None) => {
                    if nulls_first {
                        Ordering::Greater
                    } else {
                        Ordering::Less
                    }
                }
                (Some(a), Some(b)) => {
                    if descending {
                        b.cmp(a)
                    } else {
                        a.cmp(b)
                    }
                }
            });
            order.extend(decoded.into_iter().map(|(i, _)| i));
        }
        // `take` needs every element position exactly once, including those
        // under NULL rows (which the loop above skipped); their ranges are
        // still part of the value buffer, so fill them in unchanged.
        if order.len() != binary.len() {
            let mut covered = vec![false; binary.len()];
            for &i in &order {
                covered[i as usize] = true;
            }
            let mut full: Vec<u32> = Vec::with_capacity(binary.len());
            let mut sorted = order.iter().copied();
            for (i, seen) in covered.iter().enumerate() {
                if *seen {
                    full.push(sorted.next().expect("covered positions are in order"));
                } else {
                    full.push(i as u32);
                }
            }
            order = full;
        }
        let permuted = take(binary, &UInt32Array::from(order), None)?;
        Ok(ColumnarValue::Array(rebuild_list(
            &array,
            element,
            permuted,
            self.name(),
        )?))
    }
}

// ---------- Metadata relabel for containers: decimal_arb_restamp ----------

/// The fields inside a container, of the kinds that [`DecimalArbRestampFunc`]
/// relabels.
pub(super) fn container_fields(data_type: &DataType) -> &[FieldRef] {
    match data_type {
        DataType::Struct(fields) => fields,
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _) => std::slice::from_ref(field),
        _ => &[],
    }
}

/// `data` as `target`, which differs in field metadata only: the Arrow data
/// layout does not encode it, but every container inside names its own type.
fn retype(data: ArrayData, target: &DataType) -> Result<ArrayData> {
    if data.data_type() == target {
        return Ok(data);
    }
    let children = data
        .child_data()
        .iter()
        .zip(container_fields(target))
        .map(|(child, field)| retype(child.clone(), field.data_type()))
        .collect::<Result<_>>()?;
    Ok(data
        .into_builder()
        .data_type(target.clone())
        .child_data(children)
        .build()?)
}

/// A container scalar with its one-row array retyped to `target` (same
/// buffers; only field metadata differs). Non-container scalars carry their
/// metadata on the field, not the type, and pass through.
fn retype_scalar(
    scalar: datafusion::scalar::ScalarValue,
    target: &DataType,
) -> Result<datafusion::scalar::ScalarValue> {
    use arrow::array::{FixedSizeListArray, LargeListArray, ListArray, MapArray, StructArray};
    use datafusion::scalar::ScalarValue;
    let retyped = |array: &dyn Array| retype(array.to_data(), target);
    Ok(match scalar {
        ScalarValue::List(a) => ScalarValue::List(Arc::new(ListArray::from(retyped(a.as_ref())?))),
        ScalarValue::LargeList(a) => {
            ScalarValue::LargeList(Arc::new(LargeListArray::from(retyped(a.as_ref())?)))
        }
        ScalarValue::FixedSizeList(a) => {
            ScalarValue::FixedSizeList(Arc::new(FixedSizeListArray::from(retyped(a.as_ref())?)))
        }
        ScalarValue::Struct(a) => {
            ScalarValue::Struct(Arc::new(StructArray::from(retyped(a.as_ref())?)))
        }
        ScalarValue::Map(a) => ScalarValue::Map(Arc::new(MapArray::from(retyped(a.as_ref())?))),
        other => other,
    })
}

/// `decimal_arb_restamp(expr, template)` — `expr` unchanged, with the
/// decimal_arb field metadata of `template`'s type stamped onto the matching
/// `LargeBinary` leaves of its own type.
///
/// DataFusion's container constructors (`make_array`, `named_struct`, …) and
/// accessors (`array_element`, …) rebuild their output field from bare data
/// types, so a decimal_arb element loses its `(precision, scale)` and the JSON
/// writer printed hex. This is a pure relabel: the caller must already have
/// brought every element to the scale the template declares. `template` is a
/// typed NULL literal whose data type carries the wanted metadata; only its
/// type is read.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct DecimalArbRestampFunc {
    signature: Signature,
}

impl Default for DecimalArbRestampFunc {
    fn default() -> Self {
        Self::new()
    }
}

impl DecimalArbRestampFunc {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }

    /// `actual` with metadata from `template` at every position where the
    /// template's field is decimal_arb and the actual leaf is `LargeBinary`.
    /// Names, nullability and layout come from `actual`; containers are paired
    /// by position, so the template only has to match in shape.
    fn merge(actual: &arrow_schema::Field, template: &arrow_schema::Field) -> arrow_schema::Field {
        if DecimalArbType::is_decimal_arb_field(template)
            && actual.data_type() == &DataType::LargeBinary
        {
            return arrow_schema::Field::new(
                actual.name(),
                DataType::LargeBinary,
                actual.is_nullable(),
            )
            .with_metadata(template.metadata().clone());
        }
        let retype = |dt: DataType| {
            arrow_schema::Field::new(actual.name(), dt, actual.is_nullable())
                .with_metadata(actual.metadata().clone())
        };
        let child = |a: &FieldRef, t: &FieldRef| Arc::new(Self::merge(a, t));
        match (actual.data_type(), template.data_type()) {
            (DataType::Struct(ac), DataType::Struct(tc)) => retype(DataType::Struct(
                ac.iter()
                    .enumerate()
                    .map(|(i, a)| match tc.get(i) {
                        Some(t) => child(a, t),
                        None => Arc::clone(a),
                    })
                    .collect::<Vec<_>>()
                    .into(),
            )),
            (
                DataType::List(a),
                DataType::List(t) | DataType::LargeList(t) | DataType::FixedSizeList(t, _),
            ) => retype(DataType::List(child(a, t))),
            (
                DataType::LargeList(a),
                DataType::List(t) | DataType::LargeList(t) | DataType::FixedSizeList(t, _),
            ) => retype(DataType::LargeList(child(a, t))),
            (
                DataType::FixedSizeList(a, n),
                DataType::List(t) | DataType::LargeList(t) | DataType::FixedSizeList(t, _),
            ) => retype(DataType::FixedSizeList(child(a, t), *n)),
            (DataType::Map(a, sorted), DataType::Map(t, _)) => {
                retype(DataType::Map(child(a, t), *sorted))
            }
            _ => actual.clone(),
        }
    }
}

impl ScalarUDFImpl for DecimalArbRestampFunc {
    fn name(&self) -> &str {
        "decimal_arb_restamp"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if arg_types.len() != 2 {
            streamling_user_bail!(
                "decimal_arb_restamp expects (value, template), got {} arguments",
                arg_types.len()
            );
        }
        Ok(arg_types.to_vec())
    }
    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        Ok(arg_types[0].clone())
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let merged = Self::merge(args.arg_fields[0].as_ref(), args.arg_fields[1].as_ref());
        Ok(Arc::new(merged.with_name(self.name())))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        use arrow::array::make_array;
        if args.args.len() != 2 {
            streamling_user_bail!("decimal_arb_restamp requires (value, template)");
        }
        let target = args.return_field.data_type().clone();
        match &args.args[0] {
            ColumnarValue::Array(array) => Ok(ColumnarValue::Array(make_array(retype(
                array.to_data(),
                &target,
            )?))),
            ColumnarValue::Scalar(scalar) => {
                // `ScalarValue::try_from_array` rebuilds a container scalar
                // with a fresh element field, dropping the metadata again, so
                // the scalar's own one-row array is retyped afterwards.
                let scalar = datafusion::scalar::ScalarValue::try_from_array(
                    scalar.to_array()?.as_ref(),
                    0,
                )?;
                Ok(ColumnarValue::Scalar(retype_scalar(scalar, &target)?))
            }
        }
    }
}

// ---------- Narrowing: decimal_arb_to_decimal128 / 256 ----------

fn read_target_precision_scale(args: &ScalarFunctionArgs, op_name: &str) -> Result<(u8, i8)> {
    let p = match &args.args[1] {
        ColumnarValue::Scalar(datafusion::scalar::ScalarValue::Int64(Some(v))) if *v >= 0 => *v,
        other => {
            return Err(datafusion::error::DataFusionError::from(
                streamling_user_err!(
                    "{}: target precision must be a non-negative Int64 literal (got {:?})",
                    op_name,
                    other,
                ),
            ));
        }
    };
    let s = match &args.args[2] {
        ColumnarValue::Scalar(datafusion::scalar::ScalarValue::Int64(Some(v))) => *v,
        other => {
            return Err(datafusion::error::DataFusionError::from(
                streamling_user_err!(
                    "{}: target scale must be an Int64 literal (got {:?})",
                    op_name,
                    other,
                ),
            ));
        }
    };
    if p == 0 || p > i8::MAX as i64 {
        return Err(datafusion::error::DataFusionError::from(
            streamling_user_err!("{}: target precision out of range (got {})", op_name, p,),
        ));
    }
    if s < i8::MIN as i64 || s > i8::MAX as i64 {
        return Err(datafusion::error::DataFusionError::from(
            streamling_user_err!("{}: target scale out of range (got {})", op_name, s,),
        ));
    }
    Ok((p as u8, s as i8))
}

fn read_return_field_precision_scale(args: &ReturnFieldArgs, op_name: &str) -> Result<(u8, i8)> {
    let p = match args.scalar_arguments.get(1).copied().flatten() {
        Some(datafusion::scalar::ScalarValue::Int64(Some(v))) if *v > 0 && *v <= i8::MAX as i64 => {
            *v
        }
        _ => {
            return Err(datafusion::error::DataFusionError::from(
                streamling_user_err!(
                    "{}: target precision must be a positive Int64 literal at planning time",
                    op_name,
                ),
            ));
        }
    };
    let s = match args.scalar_arguments.get(2).copied().flatten() {
        Some(datafusion::scalar::ScalarValue::Int64(Some(v)))
            if *v >= i8::MIN as i64 && *v <= i8::MAX as i64 =>
        {
            *v
        }
        _ => {
            return Err(datafusion::error::DataFusionError::from(
                streamling_user_err!(
                    "{}: target scale must be an Int64 literal at planning time",
                    op_name,
                ),
            ));
        }
    };
    Ok((p as u8, s as i8))
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct DecimalArbToDecimal128Func {
    signature: Signature,
}

impl Default for DecimalArbToDecimal128Func {
    fn default() -> Self {
        Self::new()
    }
}

impl DecimalArbToDecimal128Func {
    pub fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![TypeSignature::Exact(vec![
                    DataType::LargeBinary,
                    DataType::Int64,
                    DataType::Int64,
                ])],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for DecimalArbToDecimal128Func {
    fn name(&self) -> &str {
        "decimal_arb_to_decimal128"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        // Default; the real shape comes from return_field_from_args.
        Ok(DataType::Decimal128(38, 0))
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let (p, s) = read_return_field_precision_scale(&args, self.name())?;
        let nullable = args.arg_fields.first().is_none_or(|f| f.is_nullable());
        Ok(Arc::new(arrow_schema::Field::new(
            self.name(),
            DataType::Decimal128(p, s),
            nullable,
        )))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() != 3 {
            streamling_user_bail!("decimal_arb_to_decimal128 requires (value, precision, scale)");
        }
        let (target_p, target_s) = read_target_precision_scale(&args, self.name())?;
        let input_field = args.arg_fields[0].as_ref();
        let (_, input_scale) = require_decimal_arb_field(input_field, self.name())?;

        let array = match &args.args[0] {
            ColumnarValue::Array(arr) => arr.clone(),
            ColumnarValue::Scalar(scalar) => scalar.to_array()?,
        };
        let lba = array
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .ok_or_else(|| {
                datafusion::error::DataFusionError::from(streamling_user_err!(
                    "{}: expected LargeBinary input",
                    self.name()
                ))
            })?;
        // Adopt as DecimalArbArray with the input scale and call to_decimal128.
        let column = args.return_field.name();
        let arb = crate::types::decimal_arb::DecimalArbArray::try_from_array_and_field(
            lba.clone(),
            input_field,
        )?;
        let _ = input_scale; // already known from try_from_array_and_field
        let out = arb.to_decimal128(target_p, target_s, column)?;
        Ok(ColumnarValue::Array(Arc::new(out)))
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct DecimalArbToDecimal256Func {
    signature: Signature,
    /// Set for a sink-side column conversion: appended to the error for a
    /// value that does not fit, which then names the input column.
    overflow_hint: Option<String>,
}

impl Default for DecimalArbToDecimal256Func {
    fn default() -> Self {
        Self::new()
    }
}

impl DecimalArbToDecimal256Func {
    pub fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![TypeSignature::Exact(vec![
                    DataType::LargeBinary,
                    DataType::Int64,
                    DataType::Int64,
                ])],
                Volatility::Immutable,
            ),
            overflow_hint: None,
        }
    }

    /// A conversion whose overflow error names the input column and ends with
    /// `hint` (the remedy the caller knows, e.g. a sink option).
    pub fn with_overflow_hint(hint: impl Into<String>) -> Self {
        Self {
            overflow_hint: Some(hint.into()),
            ..Self::new()
        }
    }
}

impl ScalarUDFImpl for DecimalArbToDecimal256Func {
    fn name(&self) -> &str {
        "decimal_arb_to_decimal256"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Decimal256(76, 0))
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let (p, s) = read_return_field_precision_scale(&args, self.name())?;
        let nullable = args.arg_fields.first().is_none_or(|f| f.is_nullable());
        Ok(Arc::new(arrow_schema::Field::new(
            self.name(),
            DataType::Decimal256(p, s),
            nullable,
        )))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() != 3 {
            streamling_user_bail!("decimal_arb_to_decimal256 requires (value, precision, scale)");
        }
        let (target_p, target_s) = read_target_precision_scale(&args, self.name())?;
        let input_field = args.arg_fields[0].as_ref();
        require_decimal_arb_field(input_field, self.name())?;

        let array = match &args.args[0] {
            ColumnarValue::Array(arr) => arr.clone(),
            ColumnarValue::Scalar(scalar) => scalar.to_array()?,
        };
        let lba = array
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .ok_or_else(|| {
                datafusion::error::DataFusionError::from(streamling_user_err!(
                    "{}: expected LargeBinary input",
                    self.name()
                ))
            })?;
        let column = match self.overflow_hint {
            Some(_) => input_field.name(),
            None => args.return_field.name(),
        };
        let arb = crate::types::decimal_arb::DecimalArbArray::try_from_array_and_field(
            lba.clone(),
            input_field,
        )?;
        let out = arb.to_decimal256_with_overflow_hint(
            target_p,
            target_s,
            column,
            self.overflow_hint.as_deref(),
        )?;
        Ok(ColumnarValue::Array(Arc::new(out)))
    }
}

// ---------- SQL numeric casts: decimal_arb_cast / decimal_arb_try_cast ----------

/// `decimal_arb_cast(value, template)` / `decimal_arb_try_cast(value,
/// template)` — `CAST` / `TRY_CAST` of a decimal_arb value to the numeric type
/// of `template`, a typed NULL literal of which only the type is read.
///
/// Arrow has no cast from the `LargeBinary` storage, so `CAST(v AS BIGINT)`
/// failed with "Unsupported CAST from LargeBinary to Int64"; the analyzer
/// rewrite (`decimal_arb_predicate_optimizer.rs`) routes such casts here. The
/// conversion rules are arrow-cast's for a `Decimal256` input, so a wide
/// column casts the way a native decimal column does:
///
/// - `Int8`…`Int64`, `UInt8`…`UInt64`: the integral part, truncated toward
///   zero (`-2.7` → `-2`).
/// - `Decimal128(p, s)` / `Decimal256(p, s)`: rescaled to `s`, a dropped
///   digit rounding half away from zero (`1.25` → `1.3`, `-1.25` → `-1.3` at
///   scale 1), then checked against `p`.
/// - `Float32` / `Float64`: the nearest representable value (arrow divides
///   two floats and can be off by an ulp); beyond the type's range,
///   ±infinity rather than an error, as arrow does.
/// - decimal_arb (a `template` carrying decimal_arb `(p, s)` metadata, for
///   `DECIMAL(p > 76, s)`; see [`DecimalArbSqlCastFunc`]): the same rule as
///   `Decimal128` / `Decimal256` — rescaled to `s` half away from zero, then
///   checked against `p` — and the template's `native_int_kind`.
///
/// A value that does not fit the target fails `decimal_arb_cast` with an
/// error naming the value and the type; `decimal_arb_try_cast` yields NULL.
///
/// Like `decimal_arb_with_meta`, these are not registered as SQL functions:
/// the analyzer rewrite holds its own instances, and SQL reaches them only
/// through `CAST` / `TRY_CAST`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct DecimalArbCastFunc {
    signature: Signature,
    /// `TRY_CAST`: an out-of-range value becomes NULL instead of an error.
    safe: bool,
}

impl DecimalArbCastFunc {
    pub fn cast() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
            safe: false,
        }
    }

    pub fn try_cast() -> Self {
        Self {
            safe: true,
            ..Self::cast()
        }
    }

    /// Is `target` a type this function casts decimal_arb to?
    pub fn supports(target: &DataType) -> bool {
        matches!(
            target,
            DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Float32
                | DataType::Float64
                | DataType::Decimal128(_, _)
                | DataType::Decimal256(_, _)
        )
    }
}

/// Cast every value of `values` (decimal_arb at `scale`) with `convert`,
/// which returns `None` for a value out of the target's range.
fn cast_decimal_arb_values<T: arrow::datatypes::ArrowPrimitiveType>(
    values: &LargeBinaryArray,
    scale: u32,
    target: &DataType,
    safe: bool,
    convert: impl Fn(&BigDecimal) -> Option<T::Native>,
) -> Result<ArrayRef> {
    let mut builder = arrow::array::PrimitiveBuilder::<T>::with_capacity(values.len())
        .with_data_type(target.clone());
    for i in 0..values.len() {
        let Some(value) = decode_value(values, i, scale)? else {
            builder.append_null();
            continue;
        };
        match convert(value.as_bigdecimal()) {
            Some(native) => builder.append_value(native),
            None if safe => builder.append_null(),
            None => {
                return Err(streamling_user_err!(
                    "cannot cast decimal_arb value {} to {}: out of range",
                    value,
                    target
                )
                .into());
            }
        }
    }
    Ok(Arc::new(builder.finish()))
}

/// `value` rounded to `scale` digits after the point, as the native integer
/// representation of a decimal at that scale.
fn mantissa_at_scale(value: &BigDecimal, scale: i64, mode: RoundingMode) -> BigInt {
    value
        .with_scale_round(scale, mode)
        .into_bigint_and_exponent()
        .0
}

/// The nearest `f64` / `f32` to `value`: Rust's float parsing is correctly
/// rounded for any number of digits.
fn parse_float<F: std::str::FromStr>(value: &BigDecimal) -> Option<F> {
    let (digits, exponent) = value.as_bigint_and_exponent();
    format!("{digits}e{}", -exponent).parse().ok()
}

fn cast_decimal_arb(
    values: &LargeBinaryArray,
    scale: u32,
    target: &DataType,
    safe: bool,
) -> Result<ArrayRef> {
    use arrow::datatypes::{
        Decimal128Type, Decimal256Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type,
        Int64Type, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
    };
    use num_traits::ToPrimitive;
    let integral = |v: &BigDecimal| mantissa_at_scale(v, 0, RoundingMode::Down);
    // Rounded half away from zero to `scale`, then `|n| < 10^precision`.
    let decimal = |precision: u8, scale: i8| {
        let bound = BigInt::from(10).pow(u32::from(precision));
        move |v: &BigDecimal| {
            let n = mantissa_at_scale(v, i64::from(scale), RoundingMode::HalfUp);
            (n.abs() < bound).then_some(n)
        }
    };
    match target {
        DataType::Int8 => cast_decimal_arb_values::<Int8Type>(values, scale, target, safe, |v| {
            integral(v).to_i8()
        }),
        DataType::Int16 => cast_decimal_arb_values::<Int16Type>(values, scale, target, safe, |v| {
            integral(v).to_i16()
        }),
        DataType::Int32 => cast_decimal_arb_values::<Int32Type>(values, scale, target, safe, |v| {
            integral(v).to_i32()
        }),
        DataType::Int64 => cast_decimal_arb_values::<Int64Type>(values, scale, target, safe, |v| {
            integral(v).to_i64()
        }),
        DataType::UInt8 => cast_decimal_arb_values::<UInt8Type>(values, scale, target, safe, |v| {
            integral(v).to_u8()
        }),
        DataType::UInt16 => {
            cast_decimal_arb_values::<UInt16Type>(values, scale, target, safe, |v| {
                integral(v).to_u16()
            })
        }
        DataType::UInt32 => {
            cast_decimal_arb_values::<UInt32Type>(values, scale, target, safe, |v| {
                integral(v).to_u32()
            })
        }
        DataType::UInt64 => {
            cast_decimal_arb_values::<UInt64Type>(values, scale, target, safe, |v| {
                integral(v).to_u64()
            })
        }
        DataType::Float32 => {
            cast_decimal_arb_values::<Float32Type>(values, scale, target, safe, parse_float)
        }
        DataType::Float64 => {
            cast_decimal_arb_values::<Float64Type>(values, scale, target, safe, parse_float)
        }
        DataType::Decimal128(p, s) => {
            let fit = decimal(*p, *s);
            cast_decimal_arb_values::<Decimal128Type>(values, scale, target, safe, |v| {
                fit(v).and_then(|n| n.to_i128())
            })
        }
        DataType::Decimal256(p, s) => {
            let fit = decimal(*p, *s);
            cast_decimal_arb_values::<Decimal256Type>(values, scale, target, safe, |v| {
                fit(v).and_then(|n| crate::types::decimal_arb::bigint_to_arrow_i256(&n))
            })
        }
        other => Err(streamling_user_err!("decimal_arb cannot be cast to {}", other).into()),
    }
}

impl ScalarUDFImpl for DecimalArbCastFunc {
    fn name(&self) -> &str {
        if self.safe {
            "decimal_arb_try_cast"
        } else {
            "decimal_arb_cast"
        }
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if arg_types.len() != 2 {
            streamling_user_bail!(
                "{} expects (value, template), got {} arguments",
                self.name(),
                arg_types.len()
            );
        }
        Ok(arg_types.to_vec())
    }
    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        Ok(arg_types[1].clone())
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        require_decimal_arb_field(args.arg_fields[0].as_ref(), self.name())?;
        let template = args.arg_fields[1].as_ref();
        // As for CAST, NULL only where the input is; TRY_CAST may add some.
        let nullable = self.safe || args.arg_fields[0].is_nullable();
        if DecimalArbType::is_decimal_arb_field(template) {
            // `DECIMAL(p > 76, s)`: the template's decimal_arb metadata, hint included.
            return Ok(Arc::new(
                template
                    .clone()
                    .with_name(self.name())
                    .with_nullable(nullable),
            ));
        }
        let target = template.data_type();
        if !Self::supports(target) {
            streamling_user_bail!("{}: decimal_arb cannot be cast to {}", self.name(), target);
        }
        Ok(Arc::new(arrow_schema::Field::new(
            self.name(),
            target.clone(),
            nullable,
        )))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() != 2 {
            streamling_user_bail!("{} requires (value, template)", self.name());
        }
        cast_decimal_arb_columnar(
            &args.args[0],
            args.arg_fields[0].as_ref(),
            args.return_field.as_ref(),
            self.safe,
            self.name(),
        )
    }
}

/// `value` (a decimal_arb `input` field) cast to the type of `target`: a
/// numeric type ([`cast_decimal_arb`]) or a decimal_arb `(p, s)`
/// ([`rescale_decimal_arb_rounded`]). A scalar in, a scalar out.
fn cast_decimal_arb_columnar(
    value: &ColumnarValue,
    input: &arrow_schema::Field,
    target: &arrow_schema::Field,
    safe: bool,
    fn_name: &str,
) -> Result<ColumnarValue> {
    let (_, scale) = require_decimal_arb_field(input, fn_name)?;
    let values = downcast_decimal_arb_array(value, fn_name, "input")?;
    let out = match DecimalArbType::precision_scale_from_field(target) {
        Some((precision, target_scale)) => rescale_decimal_arb_rounded(
            &values,
            scale,
            precision,
            target_scale,
            safe,
            target.name(),
        )?,
        None => cast_decimal_arb(&values, scale, target.data_type(), safe)?,
    };
    match value {
        ColumnarValue::Array(_) => Ok(ColumnarValue::Array(out)),
        ColumnarValue::Scalar(_) => Ok(ColumnarValue::Scalar(
            datafusion::scalar::ScalarValue::try_from_array(&out, 0)?,
        )),
    }
}

/// `values` (decimal_arb at `scale`) as decimal_arb `(precision,
/// target_scale)`: rescaled half away from zero, then checked against
/// `precision` — the rule of a `Decimal128` / `Decimal256` target, so a value
/// casts the same way on either side of precision 76.
fn rescale_decimal_arb_rounded(
    values: &LargeBinaryArray,
    scale: u32,
    precision: u32,
    target_scale: u32,
    safe: bool,
    column: &str,
) -> Result<ArrayRef> {
    let mut builder =
        DecimalArbArrayBuilder::with_capacity(values.len(), column, precision, target_scale)?;
    for i in 0..values.len() {
        let Some(value) = decode_value(values, i, scale)? else {
            builder.append_null();
            continue;
        };
        let rounded = DecimalArbValue::from_bigdecimal(
            value
                .as_bigdecimal()
                .with_scale_round(i64::from(target_scale), RoundingMode::HalfUp),
        );
        if rounded.check_fits(precision, target_scale, column).is_ok() {
            builder.append_value(&rounded)?;
        } else if safe {
            builder.append_null();
        } else {
            return Err(streamling_user_err!(
                "cannot cast decimal_arb value {} to DECIMAL({}, {}): out of range",
                value,
                precision,
                target_scale
            )
            .into());
        }
    }
    Ok(Arc::new(builder.finish().into_inner().0))
}

// ---------- SQL casts decided by the operand's type: decimal_arb_cast_numeric / _wide_decimal ----------

/// Which SQL cast a [`DecimalArbSqlCastFunc`] call stands for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DecimalArbSqlCast {
    /// `CAST` / `TRY_CAST` / `::` to `NUMERIC` or `DECIMAL` with no precision.
    Numeric,
    /// `CAST(x AS DECIMAL(p > 76, s))`.
    WideDecimal,
    /// `TRY_CAST(x AS DECIMAL(p > 76, s))`.
    TryWideDecimal,
}

/// A SQL cast whose meaning depends on whether `value` is decimal_arb, decided in the analyzer.
///
/// The SQL preprocessor cannot see types, so it writes such a cast as
/// `decimal_arb_cast_numeric(value, fallback)`,
/// `decimal_arb_cast_wide_decimal(value, fallback)` or
/// `decimal_arb_try_cast_wide_decimal(value, fallback)`, with `fallback` the
/// expression it wrote for the cast before, and the type of `value` decides:
///
/// - `value` not decimal_arb: `fallback`, unchanged — `CAST(value AS NUMERIC)`
///   (DataFusion's `Decimal128(38, 10)`), or the text round trip
///   `[try_]to_decimal_arb_from_string(CAST(value AS VARCHAR), p, s)`.
/// - `value` decimal_arb, precision-less `NUMERIC`: `value` itself. In SQL
///   (Postgres's, for one) a bare `NUMERIC` has unconstrained precision, which
///   decimal_arb already has, where `Decimal128(38, 10)` would round to 10
///   fractional digits and fail past 28 integer digits. The result is still
///   decimal_arb: `ROUND` or float arithmetic on it needs an explicit
///   precision (`NUMERIC(38, 10)`), as for the column itself.
/// - `value` decimal_arb, `DECIMAL(p > 76, s)`: `value` rescaled to `s` half
///   away from zero and checked against `p`, as `DECIMAL(p <= 76, s)` does,
///   with `fallback`'s precision, scale and `native_int_kind` (`u256` for
///   `(77..=78, 0)`). The text round trip rejected any value with more
///   significant fractional digits than `s`.
///
/// The analyzer rewrite replaces each call with the branch it takes, so only
/// that branch is evaluated; the output column is named as `fallback` would
/// be. Invoked as is, the function takes the same branch.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct DecimalArbSqlCastFunc {
    signature: Signature,
    cast: DecimalArbSqlCast,
}

impl DecimalArbSqlCastFunc {
    fn new(cast: DecimalArbSqlCast) -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
            cast,
        }
    }

    pub fn numeric() -> Self {
        Self::new(DecimalArbSqlCast::Numeric)
    }

    pub fn wide_decimal() -> Self {
        Self::new(DecimalArbSqlCast::WideDecimal)
    }

    pub fn try_wide_decimal() -> Self {
        Self::new(DecimalArbSqlCast::TryWideDecimal)
    }

    /// The SQL cast this function stands for.
    pub fn kind(&self) -> DecimalArbSqlCast {
        self.cast
    }
}

impl ScalarUDFImpl for DecimalArbSqlCastFunc {
    fn name(&self) -> &str {
        match self.cast {
            DecimalArbSqlCast::Numeric => "decimal_arb_cast_numeric",
            DecimalArbSqlCast::WideDecimal => "decimal_arb_cast_wide_decimal",
            DecimalArbSqlCast::TryWideDecimal => "decimal_arb_try_cast_wide_decimal",
        }
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if arg_types.len() != 2 {
            streamling_user_bail!(
                "{} expects (value, fallback), got {} arguments",
                self.name(),
                arg_types.len()
            );
        }
        Ok(arg_types.to_vec())
    }
    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        Ok(arg_types[1].clone())
    }
    /// Named like `fallback`, the cast the call stands for.
    fn schema_name(&self, args: &[datafusion::logical_expr::Expr]) -> Result<String> {
        match args {
            [_, fallback] => Ok(fallback.schema_name().to_string()),
            _ => streamling_user_bail!("{} requires (value, fallback)", self.name()),
        }
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let [value, fallback] = args.arg_fields else {
            streamling_user_bail!("{} requires (value, fallback)", self.name());
        };
        if !DecimalArbType::is_decimal_arb_field(value) {
            // A `CASE` over decimal_arb is a bare `LargeBinary` until the
            // analyzer restores its metadata; no cast takes raw bytes to a
            // number, so declare it as itself and let the declared-schema
            // relabel stamp its `(p, s)`, as for the `CASE` on its own.
            if self.cast == DecimalArbSqlCast::Numeric
                && value.data_type() == &DataType::LargeBinary
            {
                return Ok(value.clone());
            }
            return Ok(fallback.clone());
        }
        match self.cast {
            DecimalArbSqlCast::Numeric => Ok(value.clone()),
            DecimalArbSqlCast::WideDecimal | DecimalArbSqlCast::TryWideDecimal => {
                require_decimal_arb_field(fallback, self.name())?;
                let nullable =
                    self.cast == DecimalArbSqlCast::TryWideDecimal || value.is_nullable();
                Ok(Arc::new(fallback.as_ref().clone().with_nullable(nullable)))
            }
        }
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ([value, fallback], [value_field, _]) = (&args.args[..], &args.arg_fields[..]) else {
            streamling_user_bail!("{} requires (value, fallback)", self.name());
        };
        if !DecimalArbType::is_decimal_arb_field(value_field) {
            // Declared as itself by `return_field_from_args`.
            if self.cast == DecimalArbSqlCast::Numeric
                && value_field.data_type() == &DataType::LargeBinary
            {
                return Ok(value.clone());
            }
            return Ok(fallback.clone());
        }
        match self.cast {
            DecimalArbSqlCast::Numeric => Ok(value.clone()),
            DecimalArbSqlCast::WideDecimal | DecimalArbSqlCast::TryWideDecimal => {
                cast_decimal_arb_columnar(
                    value,
                    value_field,
                    args.return_field.as_ref(),
                    self.cast == DecimalArbSqlCast::TryWideDecimal,
                    self.name(),
                )
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::decimal_arb::DecimalArbArrayBuilder;
    use arrow::array::{BooleanArray, Decimal128Array, Decimal256Array, StringArray};
    use arrow_schema::Field;
    use std::str::FromStr;

    fn build_array(precision: u32, scale: u32, values: &[Option<&str>]) -> LargeBinaryArray {
        let mut b =
            DecimalArbArrayBuilder::with_capacity(values.len(), "x", precision, scale).unwrap();
        for v in values {
            match v {
                Some(s) => b.append_str(s).unwrap(),
                None => b.append_null(),
            }
        }
        let (raw, _, _) = b.finish().into_inner();
        raw
    }

    #[test]
    fn renders_canonical_decimal_strings() {
        let arr = build_array(100, 4, &[Some("12.3456"), None, Some("-0.0001"), Some("0")]);
        let field = DecimalArbType::field("amount", 100, 4, true).unwrap();
        let func = DecimalArbToStringFunc::new();
        let args = ScalarFunctionArgs {
            args: vec![ColumnarValue::Array(Arc::new(arr))],
            arg_fields: vec![Arc::new(field.clone())],
            number_rows: 4,
            return_field: Arc::new(Field::new("out", DataType::Utf8, true)),
            config_options: ::std::sync::Arc::new(::datafusion::config::ConfigOptions::default()),
        };
        let out = func.invoke_with_args(args).unwrap();
        let strings = match out {
            ColumnarValue::Array(arr) => arr,
            _ => panic!("expected array"),
        };
        let s = strings.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(s.value(0), "12.3456");
        assert!(s.is_null(1));
        assert_eq!(s.value(2), "-0.0001");
        assert_eq!(s.value(3), "0");
    }

    #[test]
    fn compact_variant_drops_fractional_trailing_zeros() {
        let values = [
            Some("5"),
            Some("1000"),
            Some("1.5"),
            None,
            Some("0.123456789012345678"),
        ];
        let arr = build_array(100, 18, &values);
        let field = DecimalArbType::field("amount", 100, 18, true).unwrap();
        let render = |func: &dyn ScalarUDFImpl| {
            let args = ScalarFunctionArgs {
                args: vec![ColumnarValue::Array(Arc::new(arr.clone()))],
                arg_fields: vec![Arc::new(field.clone())],
                number_rows: values.len(),
                return_field: Arc::new(Field::new("out", DataType::Utf8, true)),
                config_options: ::std::sync::Arc::new(
                    ::datafusion::config::ConfigOptions::default(),
                ),
            };
            let ColumnarValue::Array(out) = func.invoke_with_args(args).unwrap() else {
                panic!("expected array");
            };
            let s = out.as_any().downcast_ref::<StringArray>().unwrap().clone();
            (0..s.len())
                .map(|i| (!s.is_null(i)).then(|| s.value(i).to_string()))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            render(&DecimalArbToCompactStringFunc::new()),
            vec![
                Some("5".into()),
                Some("1000".into()),
                Some("1.5".into()),
                None,
                Some("0.123456789012345678".into()),
            ]
        );
        assert_eq!(
            render(&DecimalArbToStringFunc::new())[0].as_deref(),
            Some("5.000000000000000000"),
            "the default form keeps the column scale"
        );
    }

    #[test]
    fn rejects_non_decimal_arb_field() {
        let arr = LargeBinaryArray::from_iter_values([&[0x00u8, 0x01u8] as &[u8]]);
        let field = Field::new("x", DataType::LargeBinary, true); // no metadata
        let func = DecimalArbToStringFunc::new();
        let args = ScalarFunctionArgs {
            args: vec![ColumnarValue::Array(Arc::new(arr))],
            arg_fields: vec![Arc::new(field)],
            number_rows: 1,
            return_field: Arc::new(Field::new("out", DataType::Utf8, true)),
            config_options: ::std::sync::Arc::new(::datafusion::config::ConfigOptions::default()),
        };
        assert!(func.invoke_with_args(args).is_err());
    }

    // ------- arithmetic UDFs -------

    fn build_decimal_arb_array(
        precision: u32,
        scale: u32,
        values: &[Option<&str>],
    ) -> LargeBinaryArray {
        let mut b =
            DecimalArbArrayBuilder::with_capacity(values.len(), "x", precision, scale).unwrap();
        for v in values {
            match v {
                Some(s) => b.append_str(s).unwrap(),
                None => b.append_null(),
            }
        }
        let (raw, _, _) = b.finish().into_inner();
        raw
    }

    fn invoke_binary_op(
        func: &dyn ScalarUDFImpl,
        lhs: (LargeBinaryArray, u32, u32, &str),
        rhs: (LargeBinaryArray, u32, u32, &str),
    ) -> Result<(LargeBinaryArray, u32, u32)> {
        let (lhs_arr, p1, s1, lhs_name) = lhs;
        let (rhs_arr, p2, s2, rhs_name) = rhs;
        let lhs_field = DecimalArbType::field(lhs_name, p1, s1, true).unwrap();
        let rhs_field = DecimalArbType::field(rhs_name, p2, s2, true).unwrap();
        let arg_fields = vec![Arc::new(lhs_field.clone()), Arc::new(rhs_field.clone())];
        // Compute return field via the UDF itself.
        let ret_args = ReturnFieldArgs {
            arg_fields: &arg_fields,
            scalar_arguments: &[None, None],
        };
        let return_field = func.return_field_from_args(ret_args).unwrap();
        let (p_out, s_out) =
            DecimalArbType::precision_scale_from_field(return_field.as_ref()).unwrap();
        let n = lhs_arr.len().max(rhs_arr.len());
        let args = ScalarFunctionArgs {
            args: vec![
                ColumnarValue::Array(Arc::new(lhs_arr)),
                ColumnarValue::Array(Arc::new(rhs_arr)),
            ],
            arg_fields,
            number_rows: n,
            return_field,
            config_options: ::std::sync::Arc::new(::datafusion::config::ConfigOptions::default()),
        };
        let out = func.invoke_with_args(args)?;
        let arr = match out {
            ColumnarValue::Array(arr) => arr,
            _ => panic!("expected array"),
        };
        Ok((
            arr.as_any()
                .downcast_ref::<LargeBinaryArray>()
                .unwrap()
                .clone(),
            p_out,
            s_out,
        ))
    }

    fn assert_eq_at(arr: &LargeBinaryArray, idx: usize, scale: u32, expected: &str) {
        let v = DecimalArbValue::from_canonical_bytes_at_scale(arr.value(idx), scale).unwrap();
        assert_eq!(
            v,
            DecimalArbValue::from_str(expected).unwrap(),
            "row {idx}: got {v}, expected {expected}"
        );
    }

    #[test]
    fn cast_udfs_preserve_input_nullability() {
        // Converting a non-null decimal_arb yields a non-null result, so the
        // ClickHouse/Postgres sink column keeps the source's nullability
        // (a non-nullable column must not silently become Nullable).
        for nullable in [true, false] {
            let input = Arc::new(DecimalArbType::field("v", 50, 10, nullable).unwrap());
            let args = ReturnFieldArgs {
                arg_fields: std::slice::from_ref(&input),
                scalar_arguments: &[None],
            };
            let to_string = DecimalArbToStringFunc::new()
                .return_field_from_args(args)
                .unwrap();
            assert_eq!(
                to_string.is_nullable(),
                nullable,
                "decimal_arb_to_string must mirror input nullability"
            );

            // The Decimal casts take (value, precision, scale) literals.
            use datafusion::common::ScalarValue;
            let p = ScalarValue::Int64(Some(50));
            let s = ScalarValue::Int64(Some(10));
            let dec_args = ReturnFieldArgs {
                arg_fields: std::slice::from_ref(&input),
                scalar_arguments: &[None, Some(&p), Some(&s)],
            };
            let to_dec128 = DecimalArbToDecimal128Func::new()
                .return_field_from_args(dec_args)
                .unwrap();
            assert_eq!(
                to_dec128.is_nullable(),
                nullable,
                "decimal_arb_to_decimal128 must mirror input nullability"
            );
        }
    }

    #[test]
    fn broadcast_len_handles_empty_and_scalar() {
        // The empty-batch + broadcast-scalar case that caused the F1 panic:
        // an empty column (0) against a length-1 scalar must yield 0, NOT 1.
        assert_eq!(broadcast_len(0, 1), 0);
        assert_eq!(broadcast_len(1, 0), 0);
        // Normal broadcast: a length-1 scalar broadcasts to the array length.
        assert_eq!(broadcast_len(3, 1), 3);
        assert_eq!(broadcast_len(1, 3), 3);
        // Equal-length arrays and scalar-scalar.
        assert_eq!(broadcast_len(5, 5), 5);
        assert_eq!(broadcast_len(1, 1), 1);
        assert_eq!(broadcast_len(0, 0), 0);
    }

    #[test]
    fn binary_op_on_empty_column_with_scalar_operand_is_empty_not_panic() {
        // Regression for F1: `amount <op> <literal>` on an empty batch. The
        // literal coerces to a length-1 decimal_arb scalar; the column is empty.
        // Must produce an empty result, not panic reading column.value(0).
        let empty = build_array(30, 4, &[]);
        let scalar = build_array(20, 0, &[Some("10")]);
        let (out, _, _) = invoke_binary_op(
            &DecimalArbAddFunc::new(),
            (empty, 30, 4, "a"),
            (scalar, 20, 0, "lit"),
        )
        .unwrap();
        assert_eq!(out.len(), 0, "empty column + scalar literal must be empty");

        // And the comparison path (the `WHERE amount > 0` shape).
        let empty = build_array(30, 4, &[]);
        let scalar = build_array(20, 0, &[Some("0")]);
        let gt = DecimalArbGtFunc::new();
        let lhs_field = Arc::new(DecimalArbType::field("a", 30, 4, true).unwrap());
        let rhs_field = Arc::new(DecimalArbType::field("lit", 20, 0, true).unwrap());
        let arg_fields = vec![lhs_field, rhs_field];
        let return_field = gt
            .return_field_from_args(ReturnFieldArgs {
                arg_fields: &arg_fields,
                scalar_arguments: &[None, None],
            })
            .unwrap();
        let out = gt
            .invoke_with_args(ScalarFunctionArgs {
                args: vec![
                    ColumnarValue::Array(Arc::new(empty)),
                    ColumnarValue::Array(Arc::new(scalar)),
                ],
                arg_fields,
                number_rows: 0,
                return_field,
                config_options: Arc::new(::datafusion::config::ConfigOptions::default()),
            })
            .unwrap();
        match out {
            ColumnarValue::Array(a) => assert_eq!(a.len(), 0, "empty > scalar must be empty"),
            _ => panic!("expected array"),
        }
    }

    #[test]
    fn mul_caps_scale_at_capped_precision() {
        // When p1 + p2 + 1 overflows MAX_PRECISION, p_out is capped. The
        // scale (s1 + s2) must be capped to p_out too, otherwise
        // validate_precision_scale rejects scale > precision and a
        // representable product turns into a runtime error.
        let (p_out, s_out) = output_precision_scale(BinaryOpKind::Mul, 40000, 33000, 40000, 33000);
        assert_eq!(p_out, MAX_PRECISION, "precision should be capped");
        assert_eq!(s_out, p_out, "scale must be capped to the capped precision");
        assert!(
            s_out <= p_out,
            "scale ({s_out}) must not exceed precision ({p_out})"
        );
        // The capped (precision, scale) pair must itself be valid — building
        // a field runs the same precision/scale validation the op output does.
        DecimalArbType::field("mul_out", p_out, s_out, true)
            .expect("capped (p, s) must be a valid decimal_arb field");
    }

    #[test]
    fn add_widens_precision_and_keeps_max_scale() {
        let lhs = build_decimal_arb_array(100, 18, &[Some("12.34"), None, Some("-1")]);
        let rhs = build_decimal_arb_array(80, 20, &[Some("0.01"), Some("9"), None]);
        let func = DecimalArbAddFunc::new();
        let (out, p_out, s_out) =
            invoke_binary_op(&func, (lhs, 100, 18, "a"), (rhs, 80, 20, "b")).unwrap();
        // add rule: max(p1-s1, p2-s2) + max(s1,s2) + 1
        // = max(82, 60) + 20 + 1 = 103 → cap at 65535 → 103
        assert_eq!((p_out, s_out), (103, 20));
        assert_eq_at(&out, 0, s_out, "12.35");
        assert!(out.is_null(1)); // NULL propagates
        assert!(out.is_null(2));
    }

    #[test]
    fn sub_works_and_preserves_signs() {
        let lhs = build_decimal_arb_array(50, 5, &[Some("100"), Some("-50.5")]);
        let rhs = build_decimal_arb_array(50, 5, &[Some("99.5"), Some("-100")]);
        let func = DecimalArbSubFunc::new();
        let (out, _p, s) = invoke_binary_op(&func, (lhs, 50, 5, "a"), (rhs, 50, 5, "b")).unwrap();
        assert_eq_at(&out, 0, s, "0.5");
        assert_eq_at(&out, 1, s, "49.5");
    }

    #[test]
    fn mul_widens_precision_and_sums_scale() {
        let lhs = build_decimal_arb_array(50, 5, &[Some("1.5")]);
        let rhs = build_decimal_arb_array(60, 10, &[Some("2.5")]);
        let func = DecimalArbMulFunc::new();
        let (out, p_out, s_out) =
            invoke_binary_op(&func, (lhs, 50, 5, "a"), (rhs, 60, 10, "b")).unwrap();
        // mul rule: p1+p2+1 = 111, s1+s2 = 15
        assert_eq!((p_out, s_out), (111, 15));
        assert_eq_at(&out, 0, s_out, "3.75");
    }

    #[test]
    fn div_uses_default_scale_18_and_half_even_rounding() {
        let lhs = build_decimal_arb_array(80, 0, &[Some("1"), Some("10"), Some("-1")]);
        let rhs = build_decimal_arb_array(80, 0, &[Some("3"), Some("4"), Some("3")]);
        let func = DecimalArbDivFunc::new();
        let (out, _p, s_out) =
            invoke_binary_op(&func, (lhs, 80, 0, "a"), (rhs, 80, 0, "b")).unwrap();
        // div rule: s_out = max(s1, 18) = 18
        assert_eq!(s_out, 18);
        assert_eq_at(&out, 0, s_out, "0.333333333333333333");
        assert_eq_at(&out, 1, s_out, "2.5");
        assert_eq_at(&out, 2, s_out, "-0.333333333333333333");
    }

    #[test]
    fn div_by_zero_errors() {
        let lhs = build_decimal_arb_array(10, 0, &[Some("10")]);
        let rhs = build_decimal_arb_array(10, 0, &[Some("0")]);
        let func = DecimalArbDivFunc::new();
        let res = invoke_binary_op(&func, (lhs, 10, 0, "a"), (rhs, 10, 0, "b"));
        match res {
            Err(e) => assert!(format!("{}", e).contains("division by zero")),
            Ok(_) => panic!("expected division by zero error"),
        }
    }

    #[test]
    fn mod_returns_signed_remainder() {
        let lhs = build_decimal_arb_array(10, 0, &[Some("10"), Some("-10")]);
        let rhs = build_decimal_arb_array(10, 0, &[Some("3"), Some("3")]);
        let func = DecimalArbModFunc::new();
        let (out, _p, s_out) =
            invoke_binary_op(&func, (lhs, 10, 0, "a"), (rhs, 10, 0, "b")).unwrap();
        assert_eq_at(&out, 0, s_out, "1");
        assert_eq_at(&out, 1, s_out, "-1");
    }

    #[test]
    fn neg_flips_sign_and_preserves_value() {
        let arr = build_decimal_arb_array(10, 2, &[Some("12.34"), Some("-5"), Some("0"), None]);
        let func = DecimalArbNegFunc::new();
        let field = DecimalArbType::field("x", 10, 2, true).unwrap();
        let arg_fields = vec![Arc::new(field.clone())];
        let ret_args = ReturnFieldArgs {
            arg_fields: &arg_fields,
            scalar_arguments: &[None],
        };
        let return_field = func.return_field_from_args(ret_args).unwrap();
        let args = ScalarFunctionArgs {
            args: vec![ColumnarValue::Array(Arc::new(arr))],
            arg_fields,
            number_rows: 4,
            return_field,
            config_options: ::std::sync::Arc::new(::datafusion::config::ConfigOptions::default()),
        };
        let out = match func.invoke_with_args(args).unwrap() {
            ColumnarValue::Array(a) => a,
            _ => panic!(),
        };
        let lba = out.as_any().downcast_ref::<LargeBinaryArray>().unwrap();
        assert_eq_at(lba, 0, 2, "-12.34");
        assert_eq_at(lba, 1, 2, "5");
        assert_eq_at(lba, 2, 2, "0");
        assert!(lba.is_null(3));
    }

    #[test]
    fn abs_clears_sign() {
        let arr = build_decimal_arb_array(10, 2, &[Some("-12.34"), Some("5"), Some("-0")]);
        let func = DecimalArbAbsFunc::new();
        let field = DecimalArbType::field("x", 10, 2, true).unwrap();
        let arg_fields = vec![Arc::new(field.clone())];
        let ret_args = ReturnFieldArgs {
            arg_fields: &arg_fields,
            scalar_arguments: &[None],
        };
        let return_field = func.return_field_from_args(ret_args).unwrap();
        let args = ScalarFunctionArgs {
            args: vec![ColumnarValue::Array(Arc::new(arr))],
            arg_fields,
            number_rows: 3,
            return_field,
            config_options: ::std::sync::Arc::new(::datafusion::config::ConfigOptions::default()),
        };
        let out = match func.invoke_with_args(args).unwrap() {
            ColumnarValue::Array(a) => a,
            _ => panic!(),
        };
        let lba = out.as_any().downcast_ref::<LargeBinaryArray>().unwrap();
        assert_eq_at(lba, 0, 2, "12.34");
        assert_eq_at(lba, 1, 2, "5");
        assert_eq_at(lba, 2, 2, "0");
    }

    // ------- comparison UDFs -------

    fn invoke_cmp(
        func: &dyn ScalarUDFImpl,
        lhs: (LargeBinaryArray, u32, u32, &str),
        rhs: (LargeBinaryArray, u32, u32, &str),
    ) -> BooleanArray {
        let (lhs_arr, p1, s1, lhs_name) = lhs;
        let (rhs_arr, p2, s2, rhs_name) = rhs;
        let lhs_field = DecimalArbType::field(lhs_name, p1, s1, true).unwrap();
        let rhs_field = DecimalArbType::field(rhs_name, p2, s2, true).unwrap();
        let arg_fields = vec![Arc::new(lhs_field), Arc::new(rhs_field)];
        let ret_args = ReturnFieldArgs {
            arg_fields: &arg_fields,
            scalar_arguments: &[None, None],
        };
        let return_field = func.return_field_from_args(ret_args).unwrap();
        let n = lhs_arr.len().max(rhs_arr.len());
        let args = ScalarFunctionArgs {
            args: vec![
                ColumnarValue::Array(Arc::new(lhs_arr)),
                ColumnarValue::Array(Arc::new(rhs_arr)),
            ],
            arg_fields,
            number_rows: n,
            return_field,
            config_options: ::std::sync::Arc::new(::datafusion::config::ConfigOptions::default()),
        };
        let out = func.invoke_with_args(args).unwrap();
        match out {
            ColumnarValue::Array(arr) => arr
                .as_any()
                .downcast_ref::<BooleanArray>()
                .expect("comparison must return BooleanArray")
                .clone(),
            _ => panic!("expected array"),
        }
    }

    #[test]
    fn eq_treats_canonically_equal_values_equal() {
        // 1.0 (scale 1) and 1.000 (scale 3) decode to the same BigDecimal.
        let lhs = build_decimal_arb_array(10, 1, &[Some("1.0"), Some("0"), None]);
        let rhs = build_decimal_arb_array(10, 3, &[Some("1.000"), Some("0.000"), Some("1")]);
        let out = invoke_cmp(
            &DecimalArbEqFunc::new(),
            (lhs, 10, 1, "a"),
            (rhs, 10, 3, "b"),
        );
        assert!(out.value(0));
        assert!(out.value(1));
        assert!(out.is_null(2));
    }

    #[test]
    fn neq_complements_eq() {
        let lhs = build_decimal_arb_array(10, 0, &[Some("1"), Some("2"), None]);
        let rhs = build_decimal_arb_array(10, 0, &[Some("1"), Some("3"), Some("0")]);
        let out = invoke_cmp(
            &DecimalArbNeqFunc::new(),
            (lhs, 10, 0, "a"),
            (rhs, 10, 0, "b"),
        );
        assert!(!out.value(0));
        assert!(out.value(1));
        assert!(out.is_null(2));
    }

    #[test]
    fn ordering_works_across_signs() {
        // i256-style negative-sort regression guard at the comparison-UDF
        // layer: -100 < -1 < 0 < 1 < 100.
        let lhs = build_decimal_arb_array(10, 0, &[Some("-100"), Some("-1"), Some("0"), Some("1")]);
        let rhs = build_decimal_arb_array(10, 0, &[Some("-1"), Some("0"), Some("1"), Some("100")]);
        let out = invoke_cmp(
            &DecimalArbLtFunc::new(),
            (lhs, 10, 0, "a"),
            (rhs, 10, 0, "b"),
        );
        for i in 0..4 {
            assert!(
                out.value(i),
                "lhs[{i}] should be less than rhs[{i}] (signed ordering)"
            );
        }
    }

    #[test]
    fn lte_includes_equality() {
        let lhs = build_decimal_arb_array(10, 2, &[Some("1.5"), Some("1.5"), Some("2.0")]);
        let rhs = build_decimal_arb_array(10, 2, &[Some("1.5"), Some("2.0"), Some("1.5")]);
        let out = invoke_cmp(
            &DecimalArbLteFunc::new(),
            (lhs, 10, 2, "a"),
            (rhs, 10, 2, "b"),
        );
        assert!(out.value(0)); // 1.5 <= 1.5
        assert!(out.value(1)); // 1.5 <= 2.0
        assert!(!out.value(2)); // 2.0 > 1.5
    }

    #[test]
    fn gt_complements_lte() {
        let lhs = build_decimal_arb_array(10, 0, &[Some("5"), Some("3")]);
        let rhs = build_decimal_arb_array(10, 0, &[Some("3"), Some("5")]);
        let out = invoke_cmp(
            &DecimalArbGtFunc::new(),
            (lhs, 10, 0, "a"),
            (rhs, 10, 0, "b"),
        );
        assert!(out.value(0));
        assert!(!out.value(1));
    }

    #[test]
    fn gte_includes_equality() {
        let lhs = build_decimal_arb_array(10, 0, &[Some("5"), Some("5")]);
        let rhs = build_decimal_arb_array(10, 0, &[Some("5"), Some("3")]);
        let out = invoke_cmp(
            &DecimalArbGteFunc::new(),
            (lhs, 10, 0, "a"),
            (rhs, 10, 0, "b"),
        );
        assert!(out.value(0));
        assert!(out.value(1));
    }

    #[test]
    fn comparison_returns_null_for_either_null_operand() {
        // SQL three-valued logic: NULL = X, X = NULL, NULL = NULL all return NULL.
        let lhs = build_decimal_arb_array(10, 0, &[None, Some("1"), None]);
        let rhs = build_decimal_arb_array(10, 0, &[Some("1"), None, None]);
        let out = invoke_cmp(
            &DecimalArbEqFunc::new(),
            (lhs, 10, 0, "a"),
            (rhs, 10, 0, "b"),
        );
        for i in 0..3 {
            assert!(out.is_null(i), "row {i} must be NULL");
        }
    }

    // ------- cast UDFs (minimal slice) -------

    #[test]
    fn to_decimal_arb_from_string_parses_at_declared_precision_scale() {
        let strings = StringArray::from(vec![Some("12.34"), None, Some("-99.5"), Some("0")]);
        let precision = datafusion::scalar::ScalarValue::Int64(Some(20));
        let scale = datafusion::scalar::ScalarValue::Int64(Some(2));

        let func = ToDecimalArbFromStringFunc::new();
        let arg_fields = vec![
            Arc::new(Field::new("text", DataType::Utf8, true)),
            Arc::new(Field::new("p", DataType::Int64, false)),
            Arc::new(Field::new("s", DataType::Int64, false)),
        ];
        let scalar_arguments: Vec<Option<&datafusion::scalar::ScalarValue>> =
            vec![None, Some(&precision), Some(&scale)];
        let ret_args = ReturnFieldArgs {
            arg_fields: &arg_fields,
            scalar_arguments: &scalar_arguments,
        };
        let return_field = func.return_field_from_args(ret_args).unwrap();

        let args = ScalarFunctionArgs {
            args: vec![
                ColumnarValue::Array(Arc::new(strings)),
                ColumnarValue::Scalar(precision),
                ColumnarValue::Scalar(scale),
            ],
            arg_fields,
            number_rows: 4,
            return_field,
            config_options: ::std::sync::Arc::new(::datafusion::config::ConfigOptions::default()),
        };
        let out = func.invoke_with_args(args).unwrap();
        let arr = match out {
            ColumnarValue::Array(a) => a,
            _ => panic!("expected array"),
        };
        let lba = arr.as_any().downcast_ref::<LargeBinaryArray>().unwrap();
        assert_eq_at(lba, 0, 2, "12.34");
        assert!(lba.is_null(1));
        assert_eq_at(lba, 2, 2, "-99.5");
        assert_eq_at(lba, 3, 2, "0");
    }

    #[test]
    fn to_decimal_arb_from_string_rejects_value_exceeding_declared_precision() {
        let strings = StringArray::from(vec![Some("123456")]);
        let precision = datafusion::scalar::ScalarValue::Int64(Some(5));
        let scale = datafusion::scalar::ScalarValue::Int64(Some(0));
        let func = ToDecimalArbFromStringFunc::new();
        let arg_fields = vec![
            Arc::new(Field::new("text", DataType::Utf8, true)),
            Arc::new(Field::new("p", DataType::Int64, false)),
            Arc::new(Field::new("s", DataType::Int64, false)),
        ];
        let scalar_arguments: Vec<Option<&datafusion::scalar::ScalarValue>> =
            vec![None, Some(&precision), Some(&scale)];
        let ret_args = ReturnFieldArgs {
            arg_fields: &arg_fields,
            scalar_arguments: &scalar_arguments,
        };
        let return_field = func.return_field_from_args(ret_args).unwrap();
        let args = ScalarFunctionArgs {
            args: vec![
                ColumnarValue::Array(Arc::new(strings)),
                ColumnarValue::Scalar(precision),
                ColumnarValue::Scalar(scale),
            ],
            arg_fields,
            number_rows: 1,
            return_field,
            config_options: ::std::sync::Arc::new(::datafusion::config::ConfigOptions::default()),
        };
        assert!(func.invoke_with_args(args).is_err());
    }

    #[test]
    fn to_decimal_arb_from_string_rejects_garbage_input() {
        let strings = StringArray::from(vec![Some("not a number")]);
        let precision = datafusion::scalar::ScalarValue::Int64(Some(10));
        let scale = datafusion::scalar::ScalarValue::Int64(Some(0));
        let func = ToDecimalArbFromStringFunc::new();
        let arg_fields = vec![
            Arc::new(Field::new("text", DataType::Utf8, true)),
            Arc::new(Field::new("p", DataType::Int64, false)),
            Arc::new(Field::new("s", DataType::Int64, false)),
        ];
        let scalar_arguments: Vec<Option<&datafusion::scalar::ScalarValue>> =
            vec![None, Some(&precision), Some(&scale)];
        let ret_args = ReturnFieldArgs {
            arg_fields: &arg_fields,
            scalar_arguments: &scalar_arguments,
        };
        let return_field = func.return_field_from_args(ret_args).unwrap();
        let args = ScalarFunctionArgs {
            args: vec![
                ColumnarValue::Array(Arc::new(strings)),
                ColumnarValue::Scalar(precision),
                ColumnarValue::Scalar(scale),
            ],
            arg_fields,
            number_rows: 1,
            return_field,
            config_options: ::std::sync::Arc::new(::datafusion::config::ConfigOptions::default()),
        };
        assert!(func.invoke_with_args(args).is_err());
    }

    // ------- cast widening: Decimal128/256 -> decimal_arb -------

    #[test]
    fn from_decimal128_widens_losslessly() {
        let dec = Decimal128Array::from(vec![Some(12345_i128), None, Some(-9876_i128)])
            .with_precision_and_scale(10, 2)
            .unwrap();
        let func = ToDecimalArbFromDecimal128Func::new();
        let arg_fields = vec![Arc::new(Field::new("x", DataType::Decimal128(10, 2), true))];
        let ret_args = ReturnFieldArgs {
            arg_fields: &arg_fields,
            scalar_arguments: &[None],
        };
        let return_field = func.return_field_from_args(ret_args).unwrap();
        assert_eq!(
            DecimalArbType::precision_scale_from_field(return_field.as_ref()),
            Some((10, 2))
        );
        let args = ScalarFunctionArgs {
            args: vec![ColumnarValue::Array(Arc::new(dec))],
            arg_fields,
            number_rows: 3,
            return_field,
            config_options: ::std::sync::Arc::new(::datafusion::config::ConfigOptions::default()),
        };
        let out = func.invoke_with_args(args).unwrap();
        let arr = match out {
            ColumnarValue::Array(a) => a,
            _ => panic!(),
        };
        let lba = arr.as_any().downcast_ref::<LargeBinaryArray>().unwrap();
        assert_eq_at(lba, 0, 2, "123.45");
        assert!(lba.is_null(1));
        assert_eq_at(lba, 2, 2, "-98.76");
    }

    #[test]
    fn from_decimal256_widens_losslessly() {
        let big = arrow::datatypes::i256::from_i128(12_345_678_901_234_i128);
        let dec = Decimal256Array::from(vec![Some(big), None])
            .with_precision_and_scale(40, 5)
            .unwrap();
        let func = ToDecimalArbFromDecimal256Func::new();
        let arg_fields = vec![Arc::new(Field::new("x", DataType::Decimal256(40, 5), true))];
        let ret_args = ReturnFieldArgs {
            arg_fields: &arg_fields,
            scalar_arguments: &[None],
        };
        let return_field = func.return_field_from_args(ret_args).unwrap();
        assert_eq!(
            DecimalArbType::precision_scale_from_field(return_field.as_ref()),
            Some((40, 5))
        );
        let args = ScalarFunctionArgs {
            args: vec![ColumnarValue::Array(Arc::new(dec))],
            arg_fields,
            number_rows: 2,
            return_field,
            config_options: ::std::sync::Arc::new(::datafusion::config::ConfigOptions::default()),
        };
        let out = func.invoke_with_args(args).unwrap();
        let arr = match out {
            ColumnarValue::Array(a) => a,
            _ => panic!(),
        };
        let lba = arr.as_any().downcast_ref::<LargeBinaryArray>().unwrap();
        assert_eq_at(lba, 0, 5, "123456789.01234");
        assert!(lba.is_null(1));
    }

    #[test]
    fn from_decimal128_rejects_non_decimal128_input_field() {
        let func = ToDecimalArbFromDecimal128Func::new();
        let arg_fields = vec![Arc::new(Field::new("x", DataType::Int64, false))];
        let ret_args = ReturnFieldArgs {
            arg_fields: &arg_fields,
            scalar_arguments: &[None],
        };
        assert!(func.return_field_from_args(ret_args).is_err());
    }

    // ------- cast narrowing: decimal_arb -> Decimal128/256 -------

    fn invoke_to_decimal128(
        arb: LargeBinaryArray,
        input_p: u32,
        input_s: u32,
        target_p: i64,
        target_s: i64,
    ) -> Result<arrow::array::ArrayRef> {
        let func = DecimalArbToDecimal128Func::new();
        let input_field = DecimalArbType::field("v", input_p, input_s, true).unwrap();
        let arg_fields = vec![
            Arc::new(input_field),
            Arc::new(Field::new("p", DataType::Int64, false)),
            Arc::new(Field::new("s", DataType::Int64, false)),
        ];
        let p_lit = datafusion::scalar::ScalarValue::Int64(Some(target_p));
        let s_lit = datafusion::scalar::ScalarValue::Int64(Some(target_s));
        let scalar_arguments: Vec<Option<&datafusion::scalar::ScalarValue>> =
            vec![None, Some(&p_lit), Some(&s_lit)];
        let return_field = func
            .return_field_from_args(ReturnFieldArgs {
                arg_fields: &arg_fields,
                scalar_arguments: &scalar_arguments,
            })
            .unwrap();
        let args = ScalarFunctionArgs {
            args: vec![
                ColumnarValue::Array(Arc::new(arb)),
                ColumnarValue::Scalar(p_lit),
                ColumnarValue::Scalar(s_lit),
            ],
            arg_fields,
            number_rows: 1,
            return_field,
            config_options: ::std::sync::Arc::new(::datafusion::config::ConfigOptions::default()),
        };
        let out = func.invoke_with_args(args)?;
        match out {
            ColumnarValue::Array(a) => Ok(a),
            _ => panic!(),
        }
    }

    #[test]
    fn to_decimal128_narrows_within_range() {
        // Source decimal_arb declares scale 5; "1.2345" is stored at scale 5
        // as integer 123450 (one trailing zero added). "-7" → -700_000.
        let arb = build_decimal_arb_array(20, 5, &[Some("1.2345"), Some("-7"), None]);
        let out = invoke_to_decimal128(arb, 20, 5, 20, 5).unwrap();
        let dec = out.as_any().downcast_ref::<Decimal128Array>().unwrap();
        assert_eq!(dec.value(0), 123_450_i128);
        assert_eq!(dec.value(1), -700_000_i128);
        assert!(dec.is_null(2));
    }

    #[test]
    fn to_decimal128_rejects_value_exceeding_target_precision() {
        // 100-digit value can't fit Decimal128(38).
        let mut s = String::with_capacity(40);
        s.push('1');
        for _ in 0..38 {
            s.push('0');
        }
        let arb = build_decimal_arb_array(100, 0, &[Some(&s)]);
        let err = invoke_to_decimal128(arb, 100, 0, 38, 0).unwrap_err();
        assert!(format!("{}", err).contains("Decimal128"));
    }

    #[test]
    fn to_decimal256_narrows_within_range() {
        let arb = build_decimal_arb_array(80, 10, &[Some("1234567890.0123456789")]);
        let func = DecimalArbToDecimal256Func::new();
        let input_field = DecimalArbType::field("v", 80, 10, true).unwrap();
        let arg_fields = vec![
            Arc::new(input_field),
            Arc::new(Field::new("p", DataType::Int64, false)),
            Arc::new(Field::new("s", DataType::Int64, false)),
        ];
        let p_lit = datafusion::scalar::ScalarValue::Int64(Some(50));
        let s_lit = datafusion::scalar::ScalarValue::Int64(Some(10));
        let scalar_arguments: Vec<Option<&datafusion::scalar::ScalarValue>> =
            vec![None, Some(&p_lit), Some(&s_lit)];
        let return_field = func
            .return_field_from_args(ReturnFieldArgs {
                arg_fields: &arg_fields,
                scalar_arguments: &scalar_arguments,
            })
            .unwrap();
        assert_eq!(
            return_field.data_type(),
            &DataType::Decimal256(50, 10),
            "return field must use the target (precision, scale)"
        );
        let args = ScalarFunctionArgs {
            args: vec![
                ColumnarValue::Array(Arc::new(arb)),
                ColumnarValue::Scalar(p_lit),
                ColumnarValue::Scalar(s_lit),
            ],
            arg_fields,
            number_rows: 1,
            return_field,
            config_options: ::std::sync::Arc::new(::datafusion::config::ConfigOptions::default()),
        };
        let out = func.invoke_with_args(args).unwrap();
        let arr = match out {
            ColumnarValue::Array(a) => a,
            _ => panic!(),
        };
        let dec = arr.as_any().downcast_ref::<Decimal256Array>().unwrap();
        assert_eq!(dec.len(), 1);
        assert!(!dec.is_null(0));
    }

    // ------- widening: from_int -------

    fn run_from_int(
        func: &ToDecimalArbFromIntFunc,
        arr: arrow::array::ArrayRef,
        input_dtype: DataType,
    ) -> LargeBinaryArray {
        let p_lit = datafusion::scalar::ScalarValue::Int64(Some(20));
        let s_lit = datafusion::scalar::ScalarValue::Int64(Some(0));
        let arg_fields = vec![
            Arc::new(Field::new("v", input_dtype, true)),
            Arc::new(Field::new("p", DataType::Int64, false)),
            Arc::new(Field::new("s", DataType::Int64, false)),
        ];
        let scalar_arguments: Vec<Option<&datafusion::scalar::ScalarValue>> =
            vec![None, Some(&p_lit), Some(&s_lit)];
        let return_field = func
            .return_field_from_args(ReturnFieldArgs {
                arg_fields: &arg_fields,
                scalar_arguments: &scalar_arguments,
            })
            .unwrap();
        let args = ScalarFunctionArgs {
            args: vec![
                ColumnarValue::Array(arr),
                ColumnarValue::Scalar(p_lit),
                ColumnarValue::Scalar(s_lit),
            ],
            arg_fields,
            number_rows: 3,
            return_field,
            config_options: ::std::sync::Arc::new(::datafusion::config::ConfigOptions::default()),
        };
        let out = func.invoke_with_args(args).unwrap();
        match out {
            ColumnarValue::Array(a) => a
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .unwrap()
                .clone(),
            _ => panic!("expected array"),
        }
    }

    #[test]
    fn to_decimal_arb_from_int_works_for_int32() {
        use arrow::array::Int32Array;
        let func = ToDecimalArbFromIntFunc::new();
        let arr: arrow::array::ArrayRef =
            Arc::new(Int32Array::from(vec![Some(123_i32), None, Some(-7_i32)]));
        let dec = run_from_int(&func, arr, DataType::Int32);
        assert_eq_at(&dec, 0, 0, "123");
        assert!(dec.is_null(1));
        assert_eq_at(&dec, 2, 0, "-7");
    }

    #[test]
    fn to_decimal_arb_from_int_works_for_int64() {
        use arrow::array::Int64Array;
        let func = ToDecimalArbFromIntFunc::new();
        let arr: arrow::array::ArrayRef =
            Arc::new(Int64Array::from(vec![Some(123_i64), None, Some(-7_i64)]));
        let dec = run_from_int(&func, arr, DataType::Int64);
        assert_eq_at(&dec, 0, 0, "123");
        assert!(dec.is_null(1));
        assert_eq_at(&dec, 2, 0, "-7");
    }

    #[test]
    fn to_decimal_arb_from_int_works_for_uint64() {
        use arrow::array::UInt64Array;
        let func = ToDecimalArbFromIntFunc::new();
        let arr: arrow::array::ArrayRef =
            Arc::new(UInt64Array::from(vec![Some(0_u64), None, Some(u64::MAX)]));
        let dec = run_from_int(&func, arr, DataType::UInt64);
        assert_eq_at(&dec, 0, 0, "0");
        assert!(dec.is_null(1));
        assert_eq_at(&dec, 2, 0, "18446744073709551615");
    }

    #[test]
    fn to_decimal_arb_from_int_rejects_value_exceeding_precision() {
        use arrow::array::Int32Array;
        let func = ToDecimalArbFromIntFunc::new();
        let arr = Int32Array::from(vec![Some(99999_i32)]);
        let p_lit = datafusion::scalar::ScalarValue::Int64(Some(3));
        let s_lit = datafusion::scalar::ScalarValue::Int64(Some(0));
        let arg_fields = vec![
            Arc::new(Field::new("v", DataType::Int32, false)),
            Arc::new(Field::new("p", DataType::Int64, false)),
            Arc::new(Field::new("s", DataType::Int64, false)),
        ];
        let scalar_arguments: Vec<Option<&datafusion::scalar::ScalarValue>> =
            vec![None, Some(&p_lit), Some(&s_lit)];
        let return_field = func
            .return_field_from_args(ReturnFieldArgs {
                arg_fields: &arg_fields,
                scalar_arguments: &scalar_arguments,
            })
            .unwrap();
        let args = ScalarFunctionArgs {
            args: vec![
                ColumnarValue::Array(Arc::new(arr)),
                ColumnarValue::Scalar(p_lit),
                ColumnarValue::Scalar(s_lit),
            ],
            arg_fields,
            number_rows: 1,
            return_field,
            config_options: ::std::sync::Arc::new(::datafusion::config::ConfigOptions::default()),
        };
        assert!(func.invoke_with_args(args).is_err());
    }

    #[test]
    fn operators_reject_bare_large_binary_after_planning() {
        let bytes = Arc::new(Field::new("x", DataType::LargeBinary, true));
        let decimal = Arc::new(DecimalArbType::field("y", 10, 0, true).unwrap());
        let operands = [bytes, decimal.clone()];
        for (function, planned) in [
            (
                &DecimalArbAddFunc::new() as &dyn ScalarUDFImpl,
                DataType::LargeBinary,
            ),
            (&DecimalArbEqFunc::new(), DataType::Boolean),
        ] {
            // The planner may not know yet that the bytes are a decimal_arb.
            let field = function
                .return_field_from_args(ReturnFieldArgs {
                    arg_fields: &operands,
                    scalar_arguments: &[None, None],
                })
                .unwrap();
            assert_eq!(field.data_type(), &planned);
            assert!(!DecimalArbType::is_decimal_arb_field(&field));
            check_operands(function.name(), &operands).unwrap_err();
            check_operands(function.name(), &[decimal.clone(), decimal.clone()]).unwrap();
        }
    }

    // ------- native_int_kind hint propagation through ops -------
    //
    // A binary op keeps the hint its operands agree on when the result is
    // still integer-shaped (scale 0): `UInt256 + UInt256` is a UInt256-shaped
    // value to a ClickHouse sink, which range-checks every value on write.
    // Dropping it made `a + b` over two hinted columns a config-load rejection
    // where the retired `u256_add` produced `UInt256`. An unhinted operand (a
    // coerced literal) does not strip it; mixed hints and fractional results
    // carry none.

    use crate::types::decimal_arb::NativeIntKind;

    fn hinted_field(name: &str, precision: u32, scale: u32, kind: NativeIntKind) -> FieldRef {
        let field = DecimalArbType::field(name, precision, scale, true).unwrap();
        let with_hint = DecimalArbType::with_native_int_kind(field, kind).unwrap();
        Arc::new(with_hint)
    }

    fn run_add_return_field(lhs: FieldRef, rhs: FieldRef) -> FieldRef {
        let arg_fields = vec![lhs, rhs];
        let ret_args = ReturnFieldArgs {
            arg_fields: &arg_fields,
            scalar_arguments: &[None, None],
        };
        DecimalArbAddFunc::new()
            .return_field_from_args(ret_args)
            .unwrap()
    }

    #[test]
    fn add_keeps_native_int_kind_when_both_inputs_share_it() {
        let lhs = hinted_field("a", 78, 0, NativeIntKind::U256);
        let rhs = hinted_field("b", 78, 0, NativeIntKind::U256);
        let out = run_add_return_field(lhs, rhs);
        assert_eq!(
            DecimalArbType::precision_scale_from_field(&out),
            Some((79, 0)),
            "Add widens by one digit; the sink's range check, not the precision, guards the value"
        );
        assert_eq!(
            DecimalArbType::native_int_kind_from_field_metadata(out.metadata()),
            Some(NativeIntKind::U256),
        );
    }

    #[test]
    fn div_drops_native_int_kind_because_the_result_is_fractional() {
        let lhs = hinted_field("a", 78, 0, NativeIntKind::U256);
        let rhs = hinted_field("b", 78, 0, NativeIntKind::U256);
        let arg_fields = vec![lhs, rhs];
        let out = DecimalArbDivFunc::new()
            .return_field_from_args(ReturnFieldArgs {
                arg_fields: &arg_fields,
                scalar_arguments: &[None, None],
            })
            .unwrap();
        assert_eq!(
            DecimalArbType::native_int_kind_from_field_metadata(out.metadata()),
            None,
        );
    }

    #[test]
    fn to_decimal_arb_from_string_stamps_requested_native_int_kind() {
        use datafusion::scalar::ScalarValue;
        let arg_fields: Vec<FieldRef> = vec![
            Arc::new(Field::new("t", DataType::Utf8, true)),
            Arc::new(Field::new("p", DataType::Int64, false)),
            Arc::new(Field::new("s", DataType::Int64, false)),
            Arc::new(Field::new("k", DataType::Utf8, false)),
        ];
        let p = ScalarValue::Int64(Some(78));
        let s = ScalarValue::Int64(Some(0));
        let k = ScalarValue::Utf8(Some("u256".to_string()));
        let out = ToDecimalArbFromStringFunc::new()
            .return_field_from_args(ReturnFieldArgs {
                arg_fields: &arg_fields,
                scalar_arguments: &[None, Some(&p), Some(&s), Some(&k)],
            })
            .unwrap();
        assert_eq!(
            DecimalArbType::precision_scale_from_field(&out),
            Some((78, 0))
        );
        assert_eq!(
            DecimalArbType::native_int_kind_from_field(&out),
            Some(NativeIntKind::U256)
        );
        // Without the trailing literal the result carries no hint.
        let out = ToDecimalArbFromStringFunc::new()
            .return_field_from_args(ReturnFieldArgs {
                arg_fields: &arg_fields[..3],
                scalar_arguments: &[None, Some(&p), Some(&s)],
            })
            .unwrap();
        assert_eq!(DecimalArbType::native_int_kind_from_field(&out), None);
        // An unknown kind is a planning error, not a silent no-hint.
        let bad = ScalarValue::Utf8(Some("u128".to_string()));
        assert!(
            ToDecimalArbFromStringFunc::new()
                .return_field_from_args(ReturnFieldArgs {
                    arg_fields: &arg_fields,
                    scalar_arguments: &[None, Some(&p), Some(&s), Some(&bad)],
                })
                .is_err()
        );
    }

    #[test]
    fn add_drops_native_int_kind_when_inputs_have_mixed_hints() {
        let lhs = hinted_field("a", 78, 0, NativeIntKind::U256);
        let rhs = hinted_field("b", 78, 0, NativeIntKind::I256);
        let out = run_add_return_field(lhs, rhs);
        assert_eq!(
            DecimalArbType::native_int_kind_from_field_metadata(out.metadata()),
            None,
            "mixed-hint output drops the hint (ambiguous origin)"
        );
    }

    #[test]
    fn add_keeps_native_int_kind_when_only_one_input_is_hinted() {
        // `balance + 1`: the literal is planner-coerced to an unhinted
        // decimal_arb(20, 0) and must not strip the column's hint.
        let lhs = hinted_field("a", 78, 0, NativeIntKind::U256);
        let rhs = Arc::new(DecimalArbType::field("b", 20, 0, true).unwrap());
        let out = run_add_return_field(lhs, rhs);
        assert_eq!(
            DecimalArbType::native_int_kind_from_field_metadata(out.metadata()),
            Some(NativeIntKind::U256),
        );
    }

    fn unary_return_field(func: &dyn ScalarUDFImpl, input: &FieldRef) -> FieldRef {
        func.return_field_from_args(ReturnFieldArgs {
            arg_fields: std::slice::from_ref(input),
            scalar_arguments: &[None],
        })
        .unwrap()
    }

    #[test]
    fn neg_turns_any_native_int_kind_into_i256_and_abs_keeps_it() {
        let u = hinted_field("a", 78, 0, NativeIntKind::U256);
        assert_eq!(
            DecimalArbType::native_int_kind_from_field(&unary_return_field(
                &DecimalArbNegFunc::new(),
                &u
            )),
            Some(NativeIntKind::I256),
            "-x over an unsigned column is a signed value"
        );
        assert_eq!(
            DecimalArbType::native_int_kind_from_field(&unary_return_field(
                &DecimalArbAbsFunc::new(),
                &u
            )),
            Some(NativeIntKind::U256)
        );
        let unhinted = Arc::new(DecimalArbType::field("b", 78, 0, true).unwrap());
        assert_eq!(
            DecimalArbType::native_int_kind_from_field(&unary_return_field(
                &DecimalArbNegFunc::new(),
                &unhinted
            )),
            None
        );
    }

    #[test]
    fn with_meta_and_rescale_carry_the_hint_for_an_integer_result() {
        use datafusion::scalar::ScalarValue;
        let int_lit = |v: i64| ScalarValue::Int64(Some(v));
        let lit_fields = [
            Arc::new(Field::new("p", DataType::Int64, false)),
            Arc::new(Field::new("s", DataType::Int64, false)),
            Arc::new(Field::new("k", DataType::Utf8, false)),
        ];
        // with_meta: the CASE field it relabels has no metadata, so the
        // rewrite passes the branches' hint as a literal.
        let bare: FieldRef = Arc::new(Field::new("case", DataType::LargeBinary, true));
        let (p, s, kind) = (
            int_lit(78),
            int_lit(0),
            ScalarValue::Utf8(Some("u256".into())),
        );
        let four = vec![
            bare.clone(),
            lit_fields[0].clone(),
            lit_fields[1].clone(),
            lit_fields[2].clone(),
        ];
        let out = DecimalArbWithMetaFunc::new()
            .return_field_from_args(ReturnFieldArgs {
                arg_fields: &four,
                scalar_arguments: &[None, Some(&p), Some(&s), Some(&kind)],
            })
            .unwrap();
        assert_eq!(
            DecimalArbType::precision_scale_from_field(&out),
            Some((78, 0))
        );
        assert_eq!(
            DecimalArbType::native_int_kind_from_field(&out),
            Some(NativeIntKind::U256)
        );
        // Three arguments: the original form, no hint.
        let three = vec![bare, lit_fields[0].clone(), lit_fields[1].clone()];
        let out = DecimalArbWithMetaFunc::new()
            .return_field_from_args(ReturnFieldArgs {
                arg_fields: &three,
                scalar_arguments: &[None, Some(&p), Some(&s)],
            })
            .unwrap();
        assert_eq!(DecimalArbType::native_int_kind_from_field(&out), None);

        // rescale: a UNION branch widened to the common integer precision
        // keeps its hint; a fractional target drops it.
        let hinted = hinted_field("a", 78, 0, NativeIntKind::U256);
        let (wide, frac) = (int_lit(100), int_lit(18));
        let rescale_args = vec![hinted, lit_fields[0].clone(), lit_fields[1].clone()];
        let out = DecimalArbRescaleFunc::new()
            .return_field_from_args(ReturnFieldArgs {
                arg_fields: &rescale_args,
                scalar_arguments: &[None, Some(&wide), Some(&s)],
            })
            .unwrap();
        assert_eq!(
            DecimalArbType::precision_scale_from_field(&out),
            Some((100, 0))
        );
        assert_eq!(
            DecimalArbType::native_int_kind_from_field(&out),
            Some(NativeIntKind::U256)
        );
        let out = DecimalArbRescaleFunc::new()
            .return_field_from_args(ReturnFieldArgs {
                arg_fields: &rescale_args,
                scalar_arguments: &[None, Some(&wide), Some(&frac)],
            })
            .unwrap();
        assert_eq!(DecimalArbType::native_int_kind_from_field(&out), None);
    }

    #[test]
    fn common_precision_scale_errors_past_the_cap_instead_of_clamping() {
        assert_eq!(
            common_precision_scale(&[(20, 2), (10, 4)]).unwrap(),
            (22, 4)
        );
        assert_eq!(
            common_precision_scale(&[(78, 0), (78, 0)]).unwrap(),
            (78, 0)
        );
        // 65535 integer digits + scale 32767 does not fit; a clamped (65535,
        // 32767) target would have rejected rows of the first member at run
        // time.
        let err = common_precision_scale(&[(65535, 0), (65535, 32767)])
            .unwrap_err()
            .to_string();
        assert!(err.contains("above the maximum"), "{err}");
    }

    #[test]
    fn greatest_and_array_max_carry_the_agreed_hint() {
        let a = hinted_field("a", 78, 0, NativeIntKind::U256);
        let b: FieldRef = Arc::new(DecimalArbType::field("b", 20, 0, true).unwrap());
        let c = hinted_field("c", 78, 0, NativeIntKind::I256);
        let greatest = |fields: Vec<FieldRef>| {
            let scalars = vec![None; fields.len()];
            DecimalArbExtremeFunc::greatest()
                .return_field_from_args(ReturnFieldArgs {
                    arg_fields: &fields,
                    scalar_arguments: &scalars,
                })
                .unwrap()
        };
        assert_eq!(
            DecimalArbType::native_int_kind_from_field(&greatest(vec![a.clone(), b])),
            Some(NativeIntKind::U256),
            "an unhinted operand does not strip the hint"
        );
        assert_eq!(
            DecimalArbType::native_int_kind_from_field(&greatest(vec![a.clone(), c])),
            None,
            "u256 next to i256 has no single native type"
        );
        let list: FieldRef = Arc::new(Field::new(
            "l",
            DataType::List(Arc::new(a.as_ref().clone().with_name("item"))),
            true,
        ));
        let out = DecimalArbArrayExtremeFunc::max()
            .return_field_from_args(ReturnFieldArgs {
                arg_fields: std::slice::from_ref(&list),
                scalar_arguments: &[None],
            })
            .unwrap();
        assert_eq!(
            DecimalArbType::native_int_kind_from_field(&out),
            Some(NativeIntKind::U256)
        );
    }
}
