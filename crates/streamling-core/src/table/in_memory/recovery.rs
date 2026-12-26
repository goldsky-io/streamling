//! Experimental recovery images for an aligned, quiescent in-memory table.
//! Images contain live state only. Existing readers and their marks end at restart.
pub(in crate::table) mod barrier;
pub(super) mod budget;
pub(super) mod cache;
mod page;
pub mod postgres;

use super::*;
use arrow::datatypes::Schema;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use std::collections::HashSet;
use streamling_common::formats::{
    FromArrowConverter,
    json::{FromArrowToJsonConverter, JsonToArrowConverter},
};

#[derive(Default)]
pub(super) struct DirtyKeys {
    since: Option<Version>,
    namespaces: HashMap<String, HashSet<Box<[u8]>>>,
    dropped: HashSet<String>,
}

impl DirtyKeys {
    pub(super) fn namespace_changed(&mut self, name: &str, cached: bool) {
        if cached {
            // A full rewrite would lose other namespaces' nonresident rows.
            self.namespaces.remove(name);
            self.dropped.insert(name.to_owned());
        } else {
            *self = Self::default();
        }
    }
    pub(super) fn keys(&self, name: &str) -> Option<&HashSet<Box<[u8]>>> {
        self.namespaces.get(name)
    }

    pub(super) fn record(&mut self, name: String, keys: impl Iterator<Item = Box<[u8]>>) {
        // The next base will visit every live row anyway.
        if self.since.is_some() {
            self.namespaces.entry(name).or_default().extend(keys);
        }
    }
}

/// A base image (no parent mark) or the changes since a prior image.
/// Persist it together with the aligned source positions before resuming inputs.
#[derive(Serialize, Deserialize)]
pub struct Image {
    format: u8,
    table: String,
    since: Option<Version>,
    mark: Version,
    meta: HashMap<String, Vec<u8>>,
    namespaces: Vec<NamespaceImage>,
}

#[derive(Serialize, Deserialize)]
struct NamespaceImage {
    name: String,
    schema: Schema,
    key: Vec<String>,
    versioned: bool,
    range_column: Option<String>,
    rows: Vec<Box<RawValue>>,
    // Key columns in schema order specified by `key`.
    removed: Vec<Box<RawValue>>,
}

impl Image {
    /// A base can be restored without any predecessor.
    pub fn is_base(&self) -> bool {
        self.since.is_none()
    }

    /// Count of live rows and tombstones emitted, across all namespaces.
    pub fn changed_rows(&self) -> usize {
        self.namespaces
            .iter()
            .map(|ns| ns.rows.len() + ns.removed.len())
            .sum()
    }
}

impl InMemoryBackend {
    /// Enables dirty-key tracking for a recovery-only store.
    pub fn with_recovery(table: &str, max_dead_ratio: f64) -> Result<Self> {
        let backend = Self::try_new(table, max_dead_ratio)?;
        backend.store.try_write().expect("new store").recovery = Some(DirtyKeys::default());
        Ok(backend)
    }

    /// Freezes the current image. The caller owns it until staging succeeds,
    /// including on retry. A namespace change automatically forces a fresh base.
    pub fn freeze(&self, force_base: bool) -> Result<Image> {
        if self.cache.is_some() {
            streamling_bail!("cached tables require coordinator-owned checkpoints");
        }
        let mut store = self
            .store
            .try_write()
            .map_err(|_| streamling_err!("freeze requires a quiescent table"))?;
        let dirty = store
            .recovery
            .as_ref()
            .ok_or_else(|| streamling_err!("recovery is disabled"))?;
        let since = dirty.since.filter(|_| !force_base);
        let mut namespaces = Vec::new();
        for (name, ns) in &store.namespaces {
            let mut removed = Vec::new();
            let mut live = Vec::new();
            if since.is_some() {
                let Some(keys) = dirty.namespaces.get(name) else {
                    continue;
                };
                if keys.is_empty() {
                    continue;
                }
                for key in keys {
                    match ns.index.get(key) {
                        Some(entry) => live.push(entry.location),
                        None => removed.push(key.as_ref()),
                    }
                }
            } else {
                live.extend(ns.index.values().map(|entry| entry.location));
            }
            let batch = ns.rows_at(&live)?;
            let key_schema = Arc::new(ns.spec.schema.project(&ns.key_indices)?);
            let deletes = if removed.is_empty() {
                RecordBatch::new_empty(key_schema)
            } else {
                // Only parse keys from this namespace's live converter. The durable
                // representation is typed JSON, independent of Arrow's row encoding.
                let parser = ns.converter.parser();
                let columns = ns
                    .converter
                    .convert_rows(removed.iter().map(|k| parser.parse(k)))?;
                RecordBatch::try_new(key_schema, columns)?
            };
            let image = NamespaceImage {
                name: name.clone(),
                schema: ns.spec.schema.as_ref().clone(),
                key: ns.spec.key.clone(),
                versioned: ns.spec.versioned,
                range_column: ns.spec.range_column.clone(),
                rows: encode(&batch)?,
                removed: encode(&deletes)?,
            };
            namespaces.push(image);
        }
        let mark = store.next_version;
        store.recovery = Some(DirtyKeys {
            since: Some(mark),
            ..Default::default()
        });
        Ok(Image {
            format: 1,
            table: self.table.clone(),
            since,
            mark,
            meta: store.meta.clone(),
            namespaces,
        })
    }

    /// Restores a finalized base followed by its ordered deltas to a fresh store.
    /// Only publishes a backend if the entire chain was readable.
    pub async fn recover(table: &str, max_dead_ratio: f64, images: &[Image]) -> Result<Self> {
        let backend = Self::with_recovery(table, max_dead_ratio)?;
        let mut previous = None;
        if images.is_empty() {
            streamling_bail!("empty recovery chain")
        }
        for image in images {
            if image.format != 1
                || image.table != table
                || image.since != previous
                || previous.is_some_and(|v| image.mark < v)
            {
                streamling_bail!("incompatible recovery image or broken checkpoint chain");
            }
            for ns in &image.namespaces {
                let spec = NamespaceSpec {
                    name: ns.name.clone(),
                    schema: Arc::new(ns.schema.clone()),
                    key: ns.key.clone(),
                    versioned: ns.versioned,
                    range_column: ns.range_column.clone(),
                };
                if previous.is_none() {
                    backend.create_namespace(&spec).await?;
                }
                if backend
                    .store
                    .read()
                    .await
                    .namespaces
                    .get(&ns.name)
                    .is_none_or(|n| n.spec != spec)
                {
                    streamling_bail!("namespace changed within recovery chain");
                }
                let rows = decode(spec.schema.clone(), &ns.rows)?;
                let key_indices = spec
                    .key
                    .iter()
                    .map(|k| spec.schema.index_of(k))
                    .collect::<std::result::Result<Vec<_>, _>>()?;
                let deletes = decode(Arc::new(spec.schema.project(&key_indices)?), &ns.removed)?;
                let mut tx = backend.begin().await?;
                tx.write(&ns.name, &rows, &deletes).await?;
                tx.commit().await?;
            }
            // No historical reader survives recovery. Release temporary before-images.
            let end = backend.open().await?.next_version;
            backend.finalize(Mark(end), true).await?;
            previous = Some(image.mark);
        }
        let last = images.last().expect("checked nonempty chain");
        {
            let mut store = backend.store.write().await;
            store.next_version = last.mark;
            store.floor = Mark(last.mark);
            store.meta.clone_from(&last.meta);
            store.recovery = Some(DirtyKeys {
                since: Some(last.mark),
                ..Default::default()
            });
        }
        Ok(backend)
    }
}

fn encode(batch: &RecordBatch) -> Result<Vec<Box<RawValue>>> {
    let rows = FromArrowToJsonConverter::new()
        .convert_from_batch(batch)?
        .into_iter()
        .map(|bytes| serde_json::from_slice(&bytes))
        .collect::<std::result::Result<Vec<_>, _>>()
        .streamling_context("invalid checkpoint JSON")?;
    // Reject unsupported or lossy state before it can finalize.
    if decode(batch.schema(), &rows)? != *batch {
        streamling_bail!("JSON cannot round-trip checkpoint rows");
    }
    Ok(rows)
}

fn decode(schema: arrow::datatypes::SchemaRef, rows: &[Box<RawValue>]) -> Result<RecordBatch> {
    let lines = rows
        .iter()
        .map(|row| row.get().as_bytes())
        .collect::<Vec<_>>()
        .join(&b'\n');
    let mut decoder = JsonToArrowConverter::try_new(schema, true, None, false)?;
    let batch = decoder.decode_ndjson(&lines)?;
    if batch.num_rows() != rows.len() {
        streamling_bail!("checkpoint row count mismatch");
    }
    Ok(batch)
}
