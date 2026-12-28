//! String and binary views point into shared buffers, so a copied or filtered
//! array can keep every byte of its source in memory.

use arrow::array::{
    Array, ArrayRef, AsArray, FixedSizeListArray, GenericByteViewArray, GenericListArray, MapArray,
    OffsetSizeTrait, RecordBatch, StructArray,
};
use arrow::datatypes::{ByteViewType, DataType};
use arrow::error::ArrowError;
use std::sync::Arc;

/// `batch` with its own copy of the bytes of views that keep more than they
/// use.
pub(super) fn compact_views(batch: RecordBatch) -> Result<RecordBatch, ArrowError> {
    if !batch.columns().iter().any(|c| has_views(c.data_type())) {
        return Ok(batch);
    }
    let columns = batch.columns().iter().map(compact);
    RecordBatch::try_new(batch.schema(), columns.collect::<Result<_, _>>()?)
}

fn has_views(data_type: &DataType) -> bool {
    match data_type {
        DataType::Utf8View | DataType::BinaryView => true,
        DataType::Struct(fields) => fields.iter().any(|f| has_views(f.data_type())),
        // Rebuilding a list of empty lists would lose its length.
        DataType::FixedSizeList(_, 0) => false,
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _) => has_views(field.data_type()),
        _ => false,
    }
}

fn compact(array: &ArrayRef) -> Result<ArrayRef, ArrowError> {
    if !has_views(array.data_type()) {
        return Ok(Arc::clone(array));
    }
    Ok(match array.data_type() {
        DataType::Utf8View => compact_view(array.as_string_view()),
        DataType::BinaryView => compact_view(array.as_binary_view()),
        DataType::Struct(_) => {
            let (fields, columns, nulls) = array.as_struct().clone().into_parts();
            let columns = columns.iter().map(compact).collect::<Result<_, _>>()?;
            Arc::new(StructArray::try_new(fields, columns, nulls)?)
        }
        DataType::List(_) => compact_list(array.as_list::<i32>())?,
        DataType::LargeList(_) => compact_list(array.as_list::<i64>())?,
        DataType::FixedSizeList(..) => {
            let (field, size, values, nulls) = array.as_fixed_size_list().clone().into_parts();
            let values = compact(&values)?;
            Arc::new(FixedSizeListArray::try_new(field, size, values, nulls)?)
        }
        DataType::Map(..) => {
            let (field, offsets, entries, nulls, ordered) = array.as_map().clone().into_parts();
            let entries = compact(&(Arc::new(entries) as ArrayRef))?;
            let entries = entries.as_struct().clone();
            Arc::new(MapArray::try_new(field, offsets, entries, nulls, ordered)?)
        }
        _ => Arc::clone(array),
    })
}

fn compact_view<T: ByteViewType>(array: &GenericByteViewArray<T>) -> ArrayRef {
    let held: usize = array.data_buffers().iter().map(|b| b.capacity()).sum();
    if array.total_buffer_bytes_used() < held {
        Arc::new(array.gc())
    } else {
        Arc::new(array.clone())
    }
}

fn compact_list<O: OffsetSizeTrait>(array: &GenericListArray<O>) -> Result<ArrayRef, ArrowError> {
    let (field, offsets, values, nulls) = array.clone().into_parts();
    let values = compact(&values)?;
    Ok(Arc::new(GenericListArray::try_new(
        field, offsets, values, nulls,
    )?))
}
