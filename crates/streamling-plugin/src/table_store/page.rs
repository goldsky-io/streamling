//! Rows as JSON, in bounded pages, each validated to read back the same. A
//! row's identity is its key as typed JSON, because Arrow's row encoding may
//! differ between processes.
use super::*;
use arrow::datatypes::SchemaRef;
use sha2::{Digest, Sha256};
use streamling_common::formats::{
    FromArrowConverter,
    json::{FromArrowToJsonConverter, JsonToArrowConverter},
};

pub(super) const PAGE_BYTES: usize = 256 * 1024;
pub(super) const PAGE_ROWS: usize = 128;

/// The next page of `keys`, at least one: each key's hash and its row, `None`
/// for a deleted key. A single oversized row can exceed the byte target.
pub(super) fn encode_page<'a>(
    ns: &Namespace,
    keys: &mut impl Iterator<Item = &'a Box<[u8]>>,
) -> Result<Vec<(KeyHash, Option<Vec<u8>>)>> {
    let mut page_keys = Vec::new();
    let mut locations = Vec::new();
    let mut rows: Vec<Option<Vec<u8>>> = Vec::new();
    let mut page_bytes = 0;
    for key in keys.by_ref() {
        page_keys.push(key);
        page_bytes += key.len();
        rows.push(match ns.index.get(key) {
            Some(entry) => {
                let at = entry.location;
                let row = to_json(&ns.batch(at.chunk).slice(at.row, 1))?.pop();
                page_bytes += row.as_ref().map_or(0, Vec::len);
                locations.push(at);
                row
            }
            None => None,
        });
        if page_keys.len() >= PAGE_ROWS || page_bytes >= PAGE_BYTES {
            break;
        }
    }
    let encoded = rows.iter().flatten().map(Vec::as_slice);
    if decode(&ns.spec.schema, encoded)? != ns.rows_at(&locations)? {
        streamling_bail!(
            "JSON cannot round-trip the rows of namespace '{}'",
            ns.spec.name
        );
    }
    let hashes = hash_keys(ns, page_keys.iter().map(|key| key.as_ref()))?;
    Ok(hashes.into_iter().zip(rows).collect())
}

/// The hash of each of `keys`, which are encoded like the index's.
pub(super) fn hash_keys<'a>(
    ns: &Namespace,
    keys: impl Iterator<Item = &'a [u8]>,
) -> Result<Vec<KeyHash>> {
    let parser = ns.converter.parser();
    let columns = ns
        .converter
        .convert_rows(keys.map(|key| parser.parse(key)))?;
    let schema = Arc::new(ns.spec.schema.project(&ns.key_indices)?);
    let typed = RecordBatch::try_new(Arc::clone(&schema), columns)?;
    let rows = to_json(&typed)?;
    if decode(&schema, rows.iter().map(Vec::as_slice))? != typed {
        streamling_bail!(
            "JSON cannot round-trip the keys of namespace '{}'",
            ns.spec.name
        );
    }
    Ok(rows.iter().map(|row| Sha256::digest(row).into()).collect())
}

fn to_json(batch: &RecordBatch) -> Result<Vec<Vec<u8>>> {
    Ok(FromArrowToJsonConverter::new().convert_from_batch(batch)?)
}

pub(super) fn decode<'a>(
    schema: &SchemaRef,
    rows: impl Iterator<Item = &'a [u8]>,
) -> Result<RecordBatch> {
    let rows: Vec<&[u8]> = rows.collect();
    if rows.is_empty() {
        return Ok(RecordBatch::new_empty(Arc::clone(schema)));
    }
    let batch = JsonToArrowConverter::try_new(Arc::clone(schema), true, None, false)?
        .decode_ndjson(&rows.join(&b'\n'))?;
    if batch.num_rows() != rows.len() {
        streamling_bail!("{} saved rows decoded to {}", rows.len(), batch.num_rows());
    }
    Ok(batch)
}
