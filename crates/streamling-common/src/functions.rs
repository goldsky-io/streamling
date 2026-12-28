use crate::functions::array_enumerate::ArrayEnumerateFunc;
use crate::functions::array_filter::ArrayFilterFunc;
use crate::functions::array_filter_first::ArrayFilterFirstFunc;
use crate::functions::array_filter_in::ArrayFilterInFunc;
use crate::functions::array_struct_field::ArrayStructFieldFunc;
use crate::functions::byte_reverse::ReverseBytes32Func;
use crate::functions::byte_to_hex::ByteToHexFunc;
use crate::functions::coalesce_meta::CoalesceMetaUdf;
use crate::functions::conv_base::ConvBaseFunc;
use crate::functions::current_date::VolatileCurrentDateFunc;
use crate::functions::current_time::VolatileCurrentTimeFunc;
use crate::functions::decimal_arb_builtin_shim::DecimalArbBuiltinShim;
use crate::functions::decimal_arb_ops::{
    DecimalArbAbsFunc, DecimalArbAddFunc, DecimalArbArrayExtremeFunc, DecimalArbArraySortFunc,
    DecimalArbDivFunc, DecimalArbEqFunc, DecimalArbExtremeFunc, DecimalArbGtFunc,
    DecimalArbGteFunc, DecimalArbLtFunc, DecimalArbLteFunc, DecimalArbModFunc, DecimalArbMulFunc,
    DecimalArbNegFunc, DecimalArbNeqFunc, DecimalArbRescaleFunc, DecimalArbRestampFunc,
    DecimalArbSortKeyFunc, DecimalArbSqlCastFunc, DecimalArbSubFunc, DecimalArbToDecimal128Func,
    DecimalArbToDecimal256Func, DecimalArbToStringFunc, LegacyWideIntToDecimalArbFunc,
    ToDecimalArbFromDecimal128Func, ToDecimalArbFromDecimal256Func, ToDecimalArbFromIntFunc,
    ToDecimalArbFromStringFunc, TryToDecimalArbFromStringFunc,
};
use crate::functions::from_base58::create_from_base58_udf;
use crate::functions::generate_series::GenerateSeriesFunc;
use crate::functions::gs_map_to_array_struct::create_gs_map_to_array_struct_udf;
use crate::functions::hex_to_byte::HexToByteFunc;
// The u256_ops / i256_ops UDFs have been removed. Wide integers now flow
// through decimal_arb's UDF surface (decimal_arb_add, decimal_arb_to_string,
// etc., registered below).
use crate::functions::json_objects_to_clickhouse_tuples::JsonObjectsToClickhouseTuplesFunc;
use crate::functions::keccak256::Keccak256Func;
use crate::functions::now::VolatileNowFunc;
use crate::functions::split_string_to_array::SplitStringToArrayFunc;
use crate::functions::to_large_list::ToLargeListFunc;
use crate::functions::uuid7::Uuid7Func;
use crate::functions::xxhash::XxHashFunc;
use crate::functions::zip_arrays::ZipArraysFunc;
use datafusion::logical_expr::ScalarUDF;

pub mod array_enumerate;
pub mod array_filter;
pub mod array_filter_first;
pub mod array_filter_in;
pub mod array_struct_field;
pub mod byte_reverse;
pub mod byte_to_hex;
pub mod coalesce_meta;
pub mod conv_base;
pub mod current_date;
pub mod current_time;
pub mod decimal_arb_aggregates;
pub mod decimal_arb_analyzer;
pub mod decimal_arb_builtin_shim;
pub mod decimal_arb_coercion;
pub mod decimal_arb_containers;
pub mod decimal_arb_ops;
pub mod decimal_arb_predicate_optimizer;
pub mod decimal_arb_scale_unify;
pub mod decimal_arb_sort_optimizer;
pub mod from_base58;
pub mod generate_series;
pub mod gs_map_to_array_struct;
pub mod hex_to_byte;
// The i256_ops module was deleted alongside the I256Type retirement.
pub mod json_objects_to_clickhouse_tuples;
pub mod json_string;
pub mod keccak256;
pub mod now;
pub mod pg_array_literal;
pub mod split_string_to_array;
pub mod struct_field;
pub mod to_large_list;
// The u256_ops module was deleted alongside the U256Type retirement.
pub mod util;
pub mod uuid7;
pub mod xxhash;
pub mod zip_arrays;

pub struct CommonFunctions;

impl CommonFunctions {
    pub fn functions() -> Vec<ScalarUDF> {
        vec![
            ScalarUDF::from(VolatileNowFunc::new()),
            ScalarUDF::from(VolatileCurrentTimeFunc::new()),
            ScalarUDF::from(VolatileCurrentDateFunc::new()),
            ScalarUDF::from(JsonObjectsToClickhouseTuplesFunc::new()),
            ScalarUDF::from(SplitStringToArrayFunc::new()),
            ScalarUDF::from(GenerateSeriesFunc::new()),
            ScalarUDF::from(ZipArraysFunc::new()),
            ScalarUDF::from(ArrayEnumerateFunc::new()),
            ScalarUDF::from(ArrayFilterFunc::new()),
            ScalarUDF::from(ArrayFilterFirstFunc::new()),
            ScalarUDF::from(ArrayFilterInFunc::new()),
            ScalarUDF::from(ArrayStructFieldFunc::new()),
            ScalarUDF::from(ToLargeListFunc::new()),
            ScalarUDF::from(XxHashFunc::new()),
            ScalarUDF::from(Keccak256Func::new()),
            ScalarUDF::from(ConvBaseFunc::new()),
            ScalarUDF::from(CoalesceMetaUdf::new()),
            ScalarUDF::from(json_string::JsonStringFunc::new()),
            create_from_base58_udf(),
            ScalarUDF::from(HexToByteFunc::new()),
            ScalarUDF::from(ByteToHexFunc::new()),
            ScalarUDF::from(ReverseBytes32Func::new()),
            create_gs_map_to_array_struct_udf(),
            // The U256/I256 UDFs are retired. Wide-int arithmetic and
            // conversion now happens through the decimal_arb UDFs below.
            ScalarUDF::from(Uuid7Func::new()),
            // decimal_arb functions (sink-side helpers + arithmetic)
            ScalarUDF::from(DecimalArbToStringFunc::new()),
            ScalarUDF::from(DecimalArbRescaleFunc::new()),
            ScalarUDF::from(DecimalArbRestampFunc::new()),
            // numeric-order replacements for the bytewise builtins
            ScalarUDF::from(DecimalArbExtremeFunc::greatest()),
            ScalarUDF::from(DecimalArbExtremeFunc::least()),
            ScalarUDF::from(DecimalArbArrayExtremeFunc::min()),
            ScalarUDF::from(DecimalArbArrayExtremeFunc::max()),
            ScalarUDF::from(DecimalArbArraySortFunc::new()),
            ScalarUDF::from(DecimalArbAddFunc::new()),
            ScalarUDF::from(DecimalArbSubFunc::new()),
            ScalarUDF::from(DecimalArbMulFunc::new()),
            ScalarUDF::from(DecimalArbDivFunc::new()),
            ScalarUDF::from(DecimalArbModFunc::new()),
            ScalarUDF::from(DecimalArbNegFunc::new()),
            ScalarUDF::from(DecimalArbAbsFunc::new()),
            // decimal_arb comparisons
            ScalarUDF::from(DecimalArbEqFunc::new()),
            ScalarUDF::from(DecimalArbNeqFunc::new()),
            ScalarUDF::from(DecimalArbLtFunc::new()),
            ScalarUDF::from(DecimalArbLteFunc::new()),
            ScalarUDF::from(DecimalArbGtFunc::new()),
            ScalarUDF::from(DecimalArbGteFunc::new()),
            // decimal_arb sort-key helper
            ScalarUDF::from(DecimalArbSortKeyFunc::new()),
            // decimal_arb cast UDFs
            ScalarUDF::from(ToDecimalArbFromStringFunc::new()),
            ScalarUDF::from(ToDecimalArbFromDecimal128Func::new()),
            ScalarUDF::from(ToDecimalArbFromDecimal256Func::new()),
            ScalarUDF::from(DecimalArbToDecimal128Func::new()),
            ScalarUDF::from(DecimalArbToDecimal256Func::new()),
            ScalarUDF::from(ToDecimalArbFromIntFunc::new()),
            // TRY_CAST(... AS DECIMAL(p > 76, s)) — NULL instead of an error
            ScalarUDF::from(TryToDecimalArbFromStringFunc::new()),
            // Bare NUMERIC and DECIMAL(p > 76, s) casts, decided by whether the
            // operand is decimal_arb (written by the SQL preprocessor)
            ScalarUDF::from(DecimalArbSqlCastFunc::numeric()),
            ScalarUDF::from(DecimalArbSqlCastFunc::wide_decimal()),
            ScalarUDF::from(DecimalArbSqlCastFunc::try_wide_decimal()),
            // retired streamling.u256 / streamling.i256 plugin columns
            ScalarUDF::from(LegacyWideIntToDecimalArbFunc::new()),
            // Builtins whose argument coercion refuses decimal_arb mixed with
            // other types; the shim lets them plan so the analyzer rewrite can
            // coerce the arguments (see `decimal_arb_builtin_shim`).
            DecimalArbBuiltinShim::wrap(datafusion::functions::core::greatest()),
            DecimalArbBuiltinShim::wrap(datafusion::functions::core::least()),
            DecimalArbBuiltinShim::wrap(datafusion::functions::core::coalesce()),
            DecimalArbBuiltinShim::wrap(datafusion::functions::core::nvl()),
            DecimalArbBuiltinShim::wrap(datafusion::functions::core::nvl2()),
            DecimalArbBuiltinShim::wrap(datafusion::functions::core::nullif()),
            DecimalArbBuiltinShim::wrap(datafusion::functions::math::abs()),
            DecimalArbBuiltinShim::wrap(datafusion::functions_nested::make_array::make_array_udf()),
            DecimalArbBuiltinShim::wrap(datafusion::functions_nested::array_has::array_has_udf()),
            DecimalArbBuiltinShim::wrap(
                datafusion::functions_nested::array_has::array_has_all_udf(),
            ),
            DecimalArbBuiltinShim::wrap(
                datafusion::functions_nested::array_has::array_has_any_udf(),
            ),
            DecimalArbBuiltinShim::wrap(
                datafusion::functions_nested::position::array_position_udf(),
            ),
            DecimalArbBuiltinShim::wrap(
                datafusion::functions_nested::position::array_positions_udf(),
            ),
            DecimalArbBuiltinShim::wrap(datafusion::functions_nested::remove::array_remove_udf()),
            DecimalArbBuiltinShim::wrap(datafusion::functions_nested::remove::array_remove_n_udf()),
            DecimalArbBuiltinShim::wrap(
                datafusion::functions_nested::remove::array_remove_all_udf(),
            ),
            DecimalArbBuiltinShim::wrap(datafusion::functions_nested::replace::array_replace_udf()),
            DecimalArbBuiltinShim::wrap(
                datafusion::functions_nested::replace::array_replace_n_udf(),
            ),
            DecimalArbBuiltinShim::wrap(
                datafusion::functions_nested::replace::array_replace_all_udf(),
            ),
            DecimalArbBuiltinShim::wrap(datafusion::functions_nested::concat::array_append_udf()),
            DecimalArbBuiltinShim::wrap(datafusion::functions_nested::concat::array_prepend_udf()),
            DecimalArbBuiltinShim::wrap(datafusion::functions_nested::concat::array_concat_udf()),
            DecimalArbBuiltinShim::wrap(datafusion::functions_nested::set_ops::array_union_udf()),
            DecimalArbBuiltinShim::wrap(
                datafusion::functions_nested::set_ops::array_intersect_udf(),
            ),
            DecimalArbBuiltinShim::wrap(datafusion::functions_nested::except::array_except_udf()),
        ]
    }
}
