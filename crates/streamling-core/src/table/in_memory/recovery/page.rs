//! Bounded, validated JSON pages for a quiescent namespace. A missing row
//! is a tombstone. Key identity uses typed JSON so Arrow row-encoding bytes stay process-local.
use super::*;
use anyhow::{Context, ensure};
use sha2::{Digest, Sha256};

pub(super) const PAGE_BYTES: usize = 256 * 1024;
pub(super) const PAGE_ROWS: usize = 128;

pub(super) type RowChange = (Vec<u8>, Option<Box<RawValue>>);

pub(super) fn encode_page<'a>(
    ns: &Namespace,
    keys: &mut impl Iterator<Item = &'a Box<[u8]>>,
) -> anyhow::Result<Vec<RowChange>> {
    // Serialize directly from Arrow slices; validate all live rows in a
    // page together. A single oversized row can exceed the byte target.
    let mut page_keys = Vec::new();
    let mut locations = Vec::new();
    let mut encoded_rows: Vec<Box<RawValue>> = Vec::new();
    let mut page_bytes = 0;
    for key in keys.by_ref() {
        page_keys.push(key);
        page_bytes += key.len();
        if let Some(entry) = ns.index.get(key) {
            let at = entry.location;
            let row = ns.batch(at.chunk).slice(at.row, 1);
            let bytes = FromArrowToJsonConverter::new()
                .convert_from_batch(&row)?
                .pop()
                .context("missing checkpoint row")?;
            page_bytes += bytes.len();
            encoded_rows.push(serde_json::from_slice(&bytes)?);
            locations.push(at);
        }
        if page_keys.len() >= PAGE_ROWS || page_bytes >= PAGE_BYTES {
            break;
        }
    }
    if !locations.is_empty() {
        ensure!(
            decode(ns.spec.schema.clone(), &encoded_rows)? == ns.rows_at(&locations)?,
            "JSON cannot round-trip checkpoint rows for {}",
            ns.spec.name
        );
    }
    let mut rows = encoded_rows.into_iter();
    let parser = ns.converter.parser();
    let columns = ns
        .converter
        .convert_rows(page_keys.iter().map(|k| parser.parse(k)))?;
    let key_schema = Arc::new(ns.spec.schema.project(&ns.key_indices)?);
    let typed = RecordBatch::try_new(key_schema, columns)?;
    let encoded_keys = encode(&typed)?;
    page_keys
        .into_iter()
        .zip(encoded_keys)
        .map(|(key, key_json)| {
            let hash = Sha256::digest(key_json.get().as_bytes()).to_vec();
            let row = if ns.index.contains_key(key) {
                Some(rows.next().context("missing encoded checkpoint row")?)
            } else {
                None
            };
            Ok((hash, row))
        })
        .collect()
}
