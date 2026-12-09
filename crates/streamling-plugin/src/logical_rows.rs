//! Logical event counting for packed block/slot Arrow batches.
//!
//! Flat datasets (`ethereum.logs`, `ethereum.traces`, `solana.transactions`, …)
//! emit one Arrow row per blockchain event, so `batch.num_rows()` equals the
//! event count.
//!
//! Packed datasets (`edge.evm.full_block`, `ethereum_traces_source`,
//! `edge.evm.traces_by_block`, `solana_source`, `hypercore.full_block`,
//! `edge.tron.full_block`) pack an entire block or slot into a single Arrow row
//! with nested `List<Struct>` event columns (`receipts`, `logs`, `traces`,
//! `transactions`, `instructions`, `fills`, `misc_events`, `internal_transfers`).
//! Counting `batch.num_rows()` alone under-reports logical read/write volume by
//! ~500x–5,000x.
//!
//! [`logical_event_count`] walks only known nested event-container `List<Struct>`
//! / `LargeList<Struct>` columns in `O(1)` per non-null list via Arrow offset
//! arithmetic, and returns `batch.num_rows()` directly on flat schemas with no
//! array downcasting.

use arrow::array::{Array, GenericListArray, OffsetSizeTrait, RecordBatch, StructArray};
use arrow::datatypes::DataType;

/// Top-level or nested `List<Struct>` / `LargeList<Struct>` column names whose
/// elements represent billable blockchain events inside a packed block/slot row.
///
/// Primitive lists (`topics: List<Utf8>`, `accountKeys: List<Utf8>`,
/// `signatures: List<Utf8>`) and non-event struct lists (`postTokenBalances`,
/// `preTokenBalances`, `addressTableLookups`, `rewards`) are intentionally
/// excluded so flat datasets and metadata arrays never inflate counts.
const EVENT_LIST_COLUMNS: &[&str] = &[
    "receipts",
    "logs",
    "traces",
    "transactions",
    "instructions",
    "fills",
    "misc_events",
    "internal_transfers",
    "internal_transactions",
    "events",
    "extrinsics",
    "messages",
];

/// Grouping wrapper `List<Struct>` / `LargeList<Struct>` column names that hold
/// nested event lists (`innerInstructions[].instructions[]` in Solana blocks).
/// Traversed to reach inner event lists without double-counting the wrapper
/// element itself.
const WRAPPER_LIST_COLUMNS: &[&str] = &["innerInstructions", "inner_instructions"];

/// Nested `Struct` wrapper column names traversed to reach inner event lists
/// (`transaction.message.instructions` and `meta.innerInstructions` in Solana
/// transactions).
const WRAPPER_STRUCT_COLUMNS: &[&str] = &["transaction", "message", "meta"];

/// Returns the logical event count represented by `batch`.
///
/// - Empty batches return `0`.
/// - Flat batches (no top-level packed event-list columns) return
///   `batch.num_rows()` via a schema-only fast path.
/// - Packed block/slot batches return `batch.num_rows() + nested_events`, so
///   an empty block with zero transactions still counts as 1 row (never 0).
pub fn logical_event_count(batch: &RecordBatch) -> usize {
    let base_rows = batch.num_rows();
    if base_rows == 0 {
        return 0;
    }

    let schema = batch.schema_ref();
    let mut nested_events = 0usize;
    for (idx, field) in schema.fields().iter().enumerate() {
        let name = field.name().as_str();
        if !is_event_list_column(name) || !is_struct_list_type(field.data_type()) {
            continue;
        }
        nested_events = nested_events.saturating_add(count_list_array(batch.column(idx), true));
    }

    base_rows.saturating_add(nested_events)
}

fn is_event_list_column(name: &str) -> bool {
    EVENT_LIST_COLUMNS.contains(&name)
}

fn is_wrapper_list_column(name: &str) -> bool {
    WRAPPER_LIST_COLUMNS.contains(&name)
}

fn is_wrapper_struct_column(name: &str) -> bool {
    WRAPPER_STRUCT_COLUMNS.contains(&name)
}

fn is_struct_list_type(dt: &DataType) -> bool {
    match dt {
        DataType::List(item) | DataType::LargeList(item) => {
            matches!(item.data_type(), DataType::Struct(_))
        }
        _ => false,
    }
}

/// Counts elements in a `List<Struct>` or `LargeList<Struct>` array (when
/// `count_elements` is true) and recurses into nested event containers on the
/// child `StructArray`.
fn count_list_array(array: &dyn Array, count_elements: bool) -> usize {
    match array.data_type() {
        DataType::List(_) => {
            let Some(list) = array.as_any().downcast_ref::<GenericListArray<i32>>() else {
                return 0;
            };
            count_generic_list(list, count_elements)
        }
        DataType::LargeList(_) => {
            let Some(list) = array.as_any().downcast_ref::<GenericListArray<i64>>() else {
                return 0;
            };
            count_generic_list(list, count_elements)
        }
        _ => 0,
    }
}

fn count_generic_list<O: OffsetSizeTrait>(
    list: &GenericListArray<O>,
    count_elements: bool,
) -> usize {
    if list.is_empty() {
        return 0;
    }

    let values = list.values();
    let offsets = list.value_offsets();
    let mut total = 0usize;

    if list.null_count() == 0 {
        let start = offsets[0].as_usize();
        let end = offsets[list.len()].as_usize();
        let elem_count = end.saturating_sub(start);
        if count_elements {
            total = total.saturating_add(elem_count);
        }
        if elem_count > 0 && has_nested_event_containers(values.data_type()) {
            let slice = values.slice(start, elem_count);
            total = total.saturating_add(count_struct_children(slice.as_ref()));
        }
        return total;
    }

    let recurse = has_nested_event_containers(values.data_type());
    for i in 0..list.len() {
        if list.is_null(i) {
            continue;
        }
        let start = offsets[i].as_usize();
        let end = offsets[i + 1].as_usize();
        let elem_count = end.saturating_sub(start);
        if count_elements {
            total = total.saturating_add(elem_count);
        }
        if recurse && elem_count > 0 {
            let slice = values.slice(start, elem_count);
            total = total.saturating_add(count_struct_children(slice.as_ref()));
        }
    }

    total
}

fn has_nested_event_containers(dt: &DataType) -> bool {
    let DataType::Struct(fields) = dt else {
        return false;
    };
    fields.iter().any(|f| {
        let name = f.name().as_str();
        if (is_event_list_column(name) || is_wrapper_list_column(name))
            && is_struct_list_type(f.data_type())
        {
            return true;
        }
        is_wrapper_struct_column(name) && has_nested_event_containers(f.data_type())
    })
}

fn count_struct_children(array: &dyn Array) -> usize {
    let Some(struct_arr) = array.as_any().downcast_ref::<StructArray>() else {
        return 0;
    };
    if struct_arr.is_empty() {
        return 0;
    }

    let mut total = 0usize;
    let DataType::Struct(fields) = struct_arr.data_type() else {
        return 0;
    };

    // When the struct itself has null entries, only traverse valid ranges so
    // masked-out backing elements in child lists are never counted.
    if struct_arr.null_count() == 0 {
        for (idx, field) in fields.iter().enumerate() {
            let name = field.name().as_str();
            let col = struct_arr.column(idx);
            if is_event_list_column(name) && is_struct_list_type(field.data_type()) {
                total = total.saturating_add(count_list_array(col.as_ref(), true));
            } else if is_wrapper_list_column(name) && is_struct_list_type(field.data_type()) {
                total = total.saturating_add(count_list_array(col.as_ref(), false));
            } else if is_wrapper_struct_column(name)
                && matches!(field.data_type(), DataType::Struct(_))
            {
                total = total.saturating_add(count_struct_children(col.as_ref()));
            }
        }
        return total;
    }

    for i in 0..struct_arr.len() {
        if struct_arr.is_null(i) {
            continue;
        }
        let row = struct_arr.slice(i, 1);
        for (idx, field) in fields.iter().enumerate() {
            let name = field.name().as_str();
            let col = row.column(idx);
            if is_event_list_column(name) && is_struct_list_type(field.data_type()) {
                total = total.saturating_add(count_list_array(col.as_ref(), true));
            } else if is_wrapper_list_column(name) && is_struct_list_type(field.data_type()) {
                total = total.saturating_add(count_list_array(col.as_ref(), false));
            } else if is_wrapper_struct_column(name)
                && matches!(field.data_type(), DataType::Struct(_))
            {
                total = total.saturating_add(count_struct_children(col.as_ref()));
            }
        }
    }

    total
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{
        ArrayRef, Int64Array, ListArray, ListBuilder, StringArray, StringBuilder, StructArray,
        StructBuilder, UInt64Array,
    };
    use arrow::buffer::OffsetBuffer;
    use arrow::datatypes::{Field, Fields, Schema};
    use std::sync::Arc;

    fn struct_list_field(name: &str, item_fields: Fields) -> Field {
        Field::new(
            name,
            DataType::List(Arc::new(Field::new(
                "item",
                DataType::Struct(item_fields),
                true,
            ))),
            true,
        )
    }

    fn make_list_of_structs(
        item_fields: Fields,
        values: StructArray,
        offsets: Vec<i32>,
    ) -> ArrayRef {
        Arc::new(ListArray::new(
            Arc::new(Field::new("item", DataType::Struct(item_fields), true)),
            OffsetBuffer::new(offsets.into()),
            Arc::new(values),
            None,
        ))
    }

    #[test]
    fn flat_dataset_with_primitive_lists_returns_exact_num_rows() {
        // Mimics flat `ethereum.logs` with `topics: List<Utf8>`.
        let mut topics = ListBuilder::new(StringBuilder::new());
        for _ in 0..3 {
            topics.values().append_value("0xtopic0");
            topics.values().append_value("0xtopic1");
            topics.values().append_value("0xtopic2");
            topics.append(true);
        }
        let schema = Arc::new(Schema::new(vec![
            Field::new("block_number", DataType::UInt64, false),
            Field::new(
                "topics",
                DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
                true,
            ),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(UInt64Array::from(vec![1, 1, 1])),
                Arc::new(topics.finish()),
            ],
        )
        .unwrap();

        assert_eq!(logical_event_count(&batch), 3);
    }

    #[test]
    fn evm_full_block_counts_blocks_plus_receipts_plus_logs() {
        // 2 blocks:
        // - block 1: 2 receipts (2 logs + 1 log = 3 logs)
        // - block 2: 0 receipts (empty block)
        // Expected: 2 blocks + 2 receipts + 3 logs = 7 logical events.
        let log_fields = Fields::from(vec![Field::new("address", DataType::Utf8, false)]);
        let logs_values = StructArray::new(
            log_fields.clone(),
            vec![Arc::new(StringArray::from(vec!["0xa", "0xb", "0xc"]))],
            None,
        );
        let logs_col = make_list_of_structs(log_fields.clone(), logs_values, vec![0, 2, 3]);

        let receipt_fields = Fields::from(vec![
            Field::new("tx_hash", DataType::Utf8, false),
            struct_list_field("logs", log_fields),
        ]);
        let receipts_values = StructArray::new(
            receipt_fields.clone(),
            vec![
                Arc::new(StringArray::from(vec!["0xtx1", "0xtx2"])),
                logs_col,
            ],
            None,
        );
        let receipts_col =
            make_list_of_structs(receipt_fields.clone(), receipts_values, vec![0, 2, 2]);

        let schema = Arc::new(Schema::new(vec![
            Field::new("number", DataType::UInt64, false),
            struct_list_field("receipts", receipt_fields),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(UInt64Array::from(vec![100, 101])), receipts_col],
        )
        .unwrap();

        assert_eq!(logical_event_count(&batch), 7);
        // Slicing to just the empty second block still counts as 1 row, never 0.
        assert_eq!(logical_event_count(&batch.slice(1, 1)), 1);
    }

    #[test]
    fn evm_traces_source_counts_blocks_plus_traces() {
        // 2 blocks: 4 traces in block 1, 1 trace in block 2 -> 2 + 5 = 7.
        let trace_fields = Fields::from(vec![Field::new("trace_id", DataType::Utf8, false)]);
        let traces_values = StructArray::new(
            trace_fields.clone(),
            vec![Arc::new(StringArray::from(vec![
                "t0", "t1", "t2", "t3", "t4",
            ]))],
            None,
        );
        let traces_col = make_list_of_structs(trace_fields.clone(), traces_values, vec![0, 4, 5]);

        let schema = Arc::new(Schema::new(vec![
            Field::new("block_number", DataType::UInt64, false),
            struct_list_field("traces", trace_fields),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(UInt64Array::from(vec![10, 11])), traces_col],
        )
        .unwrap();

        assert_eq!(logical_event_count(&batch), 7);
    }

    #[test]
    fn solana_slot_counts_slot_txs_top_instructions_and_inner_instructions() {
        // 1 slot with 2 transactions:
        // - tx 1: 2 top-level instructions, 1 innerInstruction group with 3 inner instructions
        // - tx 2: 1 top-level instruction, 0 innerInstruction groups
        // Plus 1 reward (non-event list, must be ignored).
        // Expected: 1 slot + 2 txs + 3 top-level ix + 3 inner ix = 9.
        let ix_fields = Fields::from(vec![Field::new("data", DataType::Utf8, false)]);

        // Top-level instructions: tx1 has [0..2], tx2 has [2..3]
        let top_ix_values = StructArray::new(
            ix_fields.clone(),
            vec![Arc::new(StringArray::from(vec!["a", "b", "c"]))],
            None,
        );
        let top_ix_list = make_list_of_structs(ix_fields.clone(), top_ix_values, vec![0, 2, 3]);

        let msg_fields = Fields::from(vec![struct_list_field("instructions", ix_fields.clone())]);
        let msg_struct = StructArray::new(msg_fields.clone(), vec![top_ix_list], None);

        let tx_inner_fields = Fields::from(vec![Field::new(
            "message",
            DataType::Struct(msg_fields),
            false,
        )]);
        let tx_inner_struct =
            StructArray::new(tx_inner_fields.clone(), vec![Arc::new(msg_struct)], None);

        // Inner instructions: 1 group containing 3 inner instructions, attached to tx1 only
        let inner_ix_values = StructArray::new(
            ix_fields.clone(),
            vec![Arc::new(StringArray::from(vec!["i1", "i2", "i3"]))],
            None,
        );
        let inner_ix_list = make_list_of_structs(ix_fields.clone(), inner_ix_values, vec![0, 3]);

        let inner_group_fields = Fields::from(vec![struct_list_field("instructions", ix_fields)]);
        let inner_group_struct =
            StructArray::new(inner_group_fields.clone(), vec![inner_ix_list], None);
        let inner_groups_list = make_list_of_structs(
            inner_group_fields.clone(),
            inner_group_struct,
            vec![0, 1, 1],
        );

        let meta_fields = Fields::from(vec![struct_list_field(
            "innerInstructions",
            inner_group_fields,
        )]);
        let meta_struct = StructArray::new(meta_fields.clone(), vec![inner_groups_list], None);

        let tx_fields = Fields::from(vec![
            Field::new("transaction", DataType::Struct(tx_inner_fields), true),
            Field::new("meta", DataType::Struct(meta_fields), true),
        ]);
        let tx_values = StructArray::new(
            tx_fields.clone(),
            vec![Arc::new(tx_inner_struct), Arc::new(meta_struct)],
            None,
        );
        let txs_col = make_list_of_structs(tx_fields.clone(), tx_values, vec![0, 2]);

        let reward_fields = Fields::from(vec![Field::new("lamports", DataType::Int64, false)]);
        let reward_values = StructArray::new(
            reward_fields.clone(),
            vec![Arc::new(Int64Array::from(vec![5000]))],
            None,
        );
        let rewards_col = make_list_of_structs(reward_fields.clone(), reward_values, vec![0, 1]);

        let schema = Arc::new(Schema::new(vec![
            Field::new("slot", DataType::UInt64, false),
            struct_list_field("transactions", tx_fields),
            struct_list_field("rewards", reward_fields),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(UInt64Array::from(vec![300_000_000])),
                txs_col,
                rewards_col,
            ],
        )
        .unwrap();

        assert_eq!(logical_event_count(&batch), 9);
    }

    #[test]
    fn hypercore_and_null_list_entries_are_handled_safely() {
        // 2 blocks: block 1 has 2 fills; block 2 has NULL fills.
        // Expected: 2 blocks + 2 fills = 4.
        let fill_fields = Fields::from(vec![Field::new("coin", DataType::Utf8, false)]);
        let mut fills_builder =
            ListBuilder::new(StructBuilder::from_fields(fill_fields.clone(), 4));
        fills_builder
            .values()
            .field_builder::<StringBuilder>(0)
            .unwrap()
            .append_value("ETH");
        fills_builder.values().append(true);
        fills_builder
            .values()
            .field_builder::<StringBuilder>(0)
            .unwrap()
            .append_value("BTC");
        fills_builder.values().append(true);
        fills_builder.append(true);
        // Second block has a NULL fills list.
        fills_builder.append(false);

        let fills_arr = fills_builder.finish();
        let schema = Arc::new(Schema::new(vec![
            Field::new("block_number", DataType::UInt64, false),
            Field::new("fills", fills_arr.data_type().clone(), true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(UInt64Array::from(vec![1, 2])), Arc::new(fills_arr)],
        )
        .unwrap();

        assert_eq!(logical_event_count(&batch), 4);
    }

    #[test]
    fn empty_batch_returns_zero() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "number",
            DataType::UInt64,
            false,
        )]));
        let batch = RecordBatch::new_empty(schema);
        assert_eq!(logical_event_count(&batch), 0);
    }
}
