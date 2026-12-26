//! Coordinator-owned recovery state. One fenced Postgres transaction updates
//! changed fragments, completed input files and the authoritative epoch.
use super::budget::Budget;
use super::page::{PAGE_BYTES, PAGE_ROWS, encode_page};
use super::*;
use anyhow::{Context, ensure};
use futures::TryStreamExt;
use sha2::{Digest, Sha256};
use sqlx::{Connection, PgConnection, PgPool, postgres::PgPoolOptions};
use std::collections::BTreeMap;
use tokio::sync::{Mutex, watch};

const PART: usize = 64 * 1024;

#[derive(Serialize, Deserialize)]
struct Catalog {
    format: u8,
    mark: Version,
    meta: HashMap<String, Vec<u8>>,
    namespaces: Vec<NamespaceImage>,
}

/// Fences one pipeline, owns its recovery tables and releases parked inputs
/// only after the checkpoint decision is durable.
pub struct PipelineRecovery {
    budget: Arc<Budget>,
    app: String,
    conn: Mutex<PgConnection>,
    pub(in crate::table::in_memory) readers: PgPool,
    pub(super) read_epoch: std::sync::atomic::AtomicI64,
    // One entry per partially emitted file. Never store offsets for completed files.
    offsets: parking_lot::Mutex<BTreeMap<String, (String, i64)>>,
    tables: parking_lot::Mutex<BTreeMap<String, Arc<InMemoryBackend>>>,
    pending_files: parking_lot::Mutex<Vec<(String, String)>>,
    decision: watch::Sender<std::result::Result<u64, String>>,
}

impl PipelineRecovery {
    /// Connect to the configured state database. The session holding the lock
    /// also executes every write, so a lost session cannot resume as a stale writer.
    pub async fn open(
        url: &str,
        schema: &str,
        app: &str,
        topology: &str,
    ) -> anyhow::Result<Arc<Self>> {
        Self::open_with_budget(url, schema, app, topology, None).await
    }

    /// Open the recovery store with a shared target for table working sets.
    pub async fn open_with_budget(
        url: &str,
        schema: &str,
        app: &str,
        topology: &str,
        memory_budget_bytes: Option<std::num::NonZeroUsize>,
    ) -> anyhow::Result<Arc<Self>> {
        let topology = format!("{:x}", Sha256::digest(topology.as_bytes()));
        let mut conn = PgConnection::connect(url)
            .await
            .context("connect to recovery Postgres")?;
        let mut tx = conn.begin().await?;
        sqlx::query("SET synchronous_commit = on")
            .execute(&mut *tx)
            .await?;
        let owner: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock(hashtextextended($1,1))")
            .bind(format!("{schema}/{app}"))
            .fetch_one(&mut *tx)
            .await?;
        ensure!(owner, "another writer owns recovery for {app}");
        let quoted = format!("\"{}\"", schema.replace('"', "\"\""));
        // Concurrent first use by different applications must serialize shared DDL.
        sqlx::query(
            "SELECT pg_advisory_xact_lock(hashtextextended('streamling.aggregate_checkpoint_schema',0))",
        ).execute(&mut *tx).await?;
        sqlx::query(&format!("CREATE SCHEMA IF NOT EXISTS {quoted}"))
            .execute(&mut *tx)
            .await?;
        sqlx::query("SELECT set_config('search_path',$1,false)")
            .bind(&quoted)
            .execute(&mut *tx)
            .await?;
        sqlx::raw_sql(include_str!("schema.sql"))
            .execute(&mut *tx)
            .await?;
        sqlx::query("SELECT set_config('search_path',$1,false)")
            .bind(format!("pg_catalog, {quoted}"))
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "INSERT INTO aggregate_checkpoint_head VALUES ($1,0,$2) ON CONFLICT DO NOTHING",
        )
        .bind(app)
        .bind(&topology)
        .execute(&mut *tx)
        .await?;
        let (epoch, saved): (i64, String) =
            sqlx::query_as("SELECT epoch,topology FROM aggregate_checkpoint_head WHERE app=$1")
                .bind(app)
                .fetch_one(&mut *tx)
                .await?;
        ensure!(
            saved == topology,
            "recovery topology changed for {app}; use a new application ID for a new input or table set"
        );
        let offsets = sqlx::query_as::<_, (String, String, i64)>(
            "SELECT path,fingerprint,consumed FROM aggregate_checkpoint_offsets WHERE app=$1",
        )
        .bind(app)
        .fetch_all(&mut *tx)
        .await?
        .into_iter()
        .map(|(path, stamp, n)| (path, (stamp, n)))
        .collect();
        tx.commit().await?;
        // Keep the fenced session exclusively for decisions. No idle read
        // connections are needed when the working set fits in memory.
        let readers = PgPoolOptions::new()
            .max_connections(4)
            .after_connect(move |conn, _| {
                let path = format!("pg_catalog, {quoted}");
                Box::pin(async move {
                    sqlx::query("SELECT set_config('search_path',$1,false)")
                        .bind(path)
                        .execute(&mut *conn)
                        .await?;
                    sqlx::query("SET default_transaction_read_only=on")
                        .execute(conn)
                        .await?;
                    Ok(())
                })
            })
            .connect_lazy(url)?;
        let (decision, _) = watch::channel(Ok(epoch.try_into()?));
        Ok(Arc::new(Self {
            read_epoch: std::sync::atomic::AtomicI64::new(epoch),
            budget: Budget::new(memory_budget_bytes),
            app: app.into(),
            conn: Mutex::new(conn),
            readers,
            offsets: parking_lot::Mutex::new(offsets),
            tables: Default::default(),
            pending_files: Default::default(),
            decision,
        }))
    }

    /// Wake the normal checkpoint producer once per interval of memory pressure.
    pub async fn memory_pressure(&self) {
        self.budget.wait().await
    }

    /// Last durable epoch, including across previous processes.
    pub fn epoch(&self) -> anyhow::Result<u64> {
        self.decision.borrow().clone().map_err(anyhow::Error::msg)
    }

    /// Unblocks every parked source with the same failure.
    pub fn fail(&self, message: String) {
        let _ = self.decision.send_replace(Err(message));
    }

    /// Wait for this or a later durable cut. A timed-out cut fails the read.
    pub async fn wait(&self, epoch: u64) -> anyhow::Result<()> {
        let mut rx = self.decision.subscribe();
        let state = rx
            .wait_for(|s| s.as_ref().is_ok_and(|e| *e >= epoch) || s.is_err())
            .await?
            .clone();
        state.map(|_| ()).map_err(anyhow::Error::msg)
    }

    /// Drop checkpointed files from this listing page. Reusing a path with
    /// different object metadata makes its stored position ambiguous.
    pub async fn covered_files(
        &self,
        files: &[(String, String)],
    ) -> anyhow::Result<HashSet<String>> {
        let mut conn = self.conn.lock().await;
        let (paths, stamps): (Vec<_>, Vec<_>) =
            files.iter().map(|(p, s)| (p.as_str(), s.as_str())).unzip();
        let mut stream = sqlx::query_as::<_, (String, bool)>(
            "SELECT f.path,f.fingerprint=k.stamp FROM aggregate_checkpoint_files f
             JOIN unnest($2::text[], $3::text[]) k(path,stamp) USING(path) WHERE f.app=$1",
        )
        .bind(&self.app)
        .bind(paths)
        .bind(stamps)
        .fetch(&mut *conn);
        let mut covered = HashSet::new();
        while let Some((path, matches)) = stream.try_next().await? {
            ensure!(matches, "checkpointed input file changed: {path}");
            covered.insert(path);
        }
        Ok(covered)
    }

    /// Readers can resume at a row boundary even when the batch size changes.
    pub fn resume_at(&self, file: &(String, String)) -> anyhow::Result<usize> {
        let offsets = self.offsets.lock();
        let Some((stamp, n)) = offsets.get(&file.0) else {
            return Ok(0);
        };
        ensure!(
            stamp == &file.1,
            "checkpointed input file changed: {}",
            file.0
        );
        Ok((*n).try_into()?)
    }

    /// A missing partial file would silently discard the unconsumed suffix.
    pub fn validate_listing(&self, paths: &HashSet<&str>) -> anyhow::Result<()> {
        for path in self.offsets.lock().keys() {
            ensure!(
                paths.contains(path.as_str()),
                "partially read input file missing: {path}"
            );
        }
        Ok(())
    }

    /// Record the emitted prefix immediately before sending a marker.
    pub fn file_prefix(&self, file: &(String, String), rows: usize) -> anyhow::Result<()> {
        if rows > 0 {
            self.offsets
                .lock()
                .insert(file.0.clone(), (file.1.clone(), rows.try_into()?));
        }
        Ok(())
    }

    /// Bound default reader fanout under small memory targets.
    pub fn memory_target(&self) -> usize {
        self.budget.limit
    }

    /// Stop admitting data while a pressure marker is being issued.
    pub fn under_pressure(&self) -> bool {
        self.budget.under_pressure()
    }

    /// Called only after the complete file has been emitted.
    pub fn file_emitted(&self, file: (String, String)) {
        self.offsets.lock().remove(&file.0);
        self.pending_files.lock().push(file);
    }

    /// Restore the catalog and key filter. Payloads are loaded on demand.
    pub async fn table(
        self: &Arc<Self>,
        name: &str,
        ratio: f64,
    ) -> anyhow::Result<Arc<InMemoryBackend>> {
        let mut backend = InMemoryBackend::with_recovery(name, ratio)?;
        backend.cache = Some(Arc::new(ColdStore {
            owner: Arc::downgrade(self),
            app: self.app.clone(),
            table: name.to_owned(),
            budget: self.budget.clone(),
        }));
        let backend = Arc::new(backend);
        let mut conn = self.conn.lock().await;
        let catalog: Option<String> = sqlx::query_scalar(
            "SELECT catalog::text FROM aggregate_checkpoint_catalog WHERE app=$1 AND tbl=$2",
        )
        .bind(&self.app)
        .bind(name)
        .fetch_optional(&mut *conn)
        .await?;
        ensure!(
            catalog.is_some() || self.epoch()? == 0,
            "missing checkpoint catalog for {name}"
        );
        if let Some(json) = catalog {
            let catalog: Catalog = serde_json::from_str(&json)?;
            ensure!(
                catalog.format == 1,
                "unknown aggregate checkpoint catalog version"
            );
            for ns in catalog.namespaces {
                let schema = Arc::new(ns.schema);
                backend
                    .create_namespace(&NamespaceSpec {
                        name: ns.name.clone(),
                        schema: schema.clone(),
                        key: ns.key,
                        versioned: ns.versioned,
                        range_column: ns.range_column,
                    })
                    .await?;
                let mut store = backend.store.write().await;
                let namespace = store
                    .namespaces
                    .get_mut(&ns.name)
                    .context("missing namespace")?;
                let cache = namespace.cache.as_mut().context("missing cache")?;
                let mut keys = sqlx::query_scalar::<_, Vec<u8>>(
                    "SELECT key_hash FROM aggregate_checkpoint_rows
                     WHERE app=$1 AND tbl=$2 AND ns=$3 AND part=0",
                )
                .bind(&self.app)
                .bind(name)
                .bind(&ns.name)
                .fetch(&mut *conn);
                let mut count = 0;
                while let Some(hash) = keys.try_next().await? {
                    cache.remember(&hash);
                    count += 1;
                }
                cache.restored(count);
                namespace.account(None);
            }
            let mut store = backend.store.write().await;
            store.next_version = catalog.mark;
            store.floor = Mark(catalog.mark);
            store.meta = catalog.meta;
            store.recovery = Some(DirtyKeys {
                since: Some(catalog.mark),
                ..Default::default()
            });
        }
        let mut tables = self.tables.lock();
        ensure!(
            !tables.contains_key(name),
            "duplicate recovery table {name}"
        );
        tables.insert(name.into(), backend.clone());
        self.budget.register(&backend);
        Ok(backend)
    }

    /// Commits a quiescent cut after its sinks acknowledged. Failure retains
    /// dirty keys and exposes the previous complete cut on restart.
    pub async fn commit(&self, epoch: u64) -> anyhow::Result<()> {
        // Reads hold a table lock while fetching misses. Take the same lock
        // order here and keep each dirty set fixed through the durable decision.
        let tables = self.tables.lock().clone();
        let mut stores = Vec::new();
        for backend in tables.values() {
            stores.push((backend, backend.store.write().await));
        }
        let mut conn = self.conn.lock().await;
        let prior = self.epoch()?;
        if epoch <= prior {
            return Ok(());
        }
        let mut tx = conn.begin().await?;
        for (backend, store) in &mut stores {
            persist(&mut tx, &self.app, backend, store).await?;
        }
        // The coordinator has parked every live reader. Persist partial
        // positions in the same transaction as the rows they produced.
        let offsets = self.offsets.lock().clone();
        sqlx::query("DELETE FROM aggregate_checkpoint_offsets WHERE app=$1")
            .bind(&self.app)
            .execute(&mut *tx)
            .await?;
        for (path, (stamp, n)) in offsets {
            sqlx::query("INSERT INTO aggregate_checkpoint_offsets VALUES ($1,$2,$3,$4)")
                .bind(&self.app)
                .bind(path)
                .bind(stamp)
                .bind(n)
                .execute(&mut *tx)
                .await?;
        }
        let count = self.pending_files.lock().len();
        for start in (0..count).step_by(PAGE_ROWS) {
            let page = self.pending_files.lock()[start..count.min(start + PAGE_ROWS)].to_vec();
            let (paths, stamps): (Vec<_>, Vec<_>) = page.into_iter().unzip();
            sqlx::query(
                "INSERT INTO aggregate_checkpoint_files SELECT $1,* FROM unnest($2::text[],$3::text[])",
            ).bind(&self.app).bind(paths).bind(stamps).execute(&mut *tx).await?;
        }
        let updated =
            sqlx::query("UPDATE aggregate_checkpoint_head SET epoch=$1 WHERE app=$2 AND epoch=$3")
                .bind(i64::try_from(epoch)?)
                .bind(&self.app)
                .bind(i64::try_from(prior)?)
                .execute(&mut *tx)
                .await?;
        ensure!(updated.rows_affected() == 1, "checkpoint head changed");
        tx.commit().await?;
        self.pending_files.lock().drain(..count);
        drop(conn);
        for (_, store) in &mut stores {
            store.recovery = Some(DirtyKeys {
                since: Some(store.next_version),
                ..Default::default()
            });
            for namespace in store.namespaces.values_mut() {
                namespace.after_checkpoint();
            }
        }
        // Publish the epoch while still holding the table guards so cold
        // queries always check the head corresponding to their overlay.
        self.read_epoch
            .store(epoch.try_into()?, std::sync::atomic::Ordering::Release);
        drop(stores);
        self.budget.committed();
        self.budget.reclaim(false)?;
        let _ = self.decision.send_replace(Ok(epoch));
        Ok(())
    }
}

async fn persist(
    conn: &mut PgConnection,
    app: &str,
    backend: &InMemoryBackend,
    store: &mut Store,
) -> anyhow::Result<()> {
    let dirty = store
        .recovery
        .as_ref()
        .context("missing dirty-key tracker")?;
    let base = dirty.since.is_none();
    if base {
        sqlx::query("DELETE FROM aggregate_checkpoint_rows WHERE app=$1 AND tbl=$2")
            .bind(app)
            .bind(&backend.table)
            .execute(&mut *conn)
            .await?;
    }
    if !base {
        for name in &dirty.dropped {
            sqlx::query("DELETE FROM aggregate_checkpoint_rows WHERE app=$1 AND tbl=$2 AND ns=$3")
                .bind(app)
                .bind(&backend.table)
                .bind(name)
                .execute(&mut *conn)
                .await?;
        }
    }
    let mut namespaces = Vec::new();
    for (name, ns) in &mut store.namespaces {
        namespaces.push(NamespaceImage {
            name: name.clone(),
            schema: ns.spec.schema.as_ref().clone(),
            key: ns.spec.key.clone(),
            versioned: ns.spec.versioned,
            range_column: ns.spec.range_column.clone(),
            rows: vec![],
            removed: vec![],
        });
        let keys: Box<dyn Iterator<Item = &Box<[u8]>> + Send> = if base {
            Box::new(ns.index.keys())
        } else if let Some(keys) = dirty.namespaces.get(name) {
            Box::new(keys.iter())
        } else {
            continue;
        };
        let mut keys = keys.peekable();
        let mut changed = 0;
        let mut payload_bytes = 0;
        while keys.peek().is_some() {
            let page = encode_page(ns, &mut keys)?;
            let mut fragments = Fragments::default();
            let mut hashes = Vec::new();
            let mut lengths = Vec::new();
            for (hash, row) in page {
                let mut length = 0;
                if let Some(row) = row {
                    // A failed commit can only add false positives. Deletions
                    // keep their bits until the next restart.
                    ns.cache.as_mut().context("missing cache")?.remember(&hash);
                    let bytes = row.get().as_bytes();
                    let old: BTreeMap<i32, Vec<u8>> = if bytes.len() > PART && !base {
                        sqlx::query_as(
                            "SELECT part, digest FROM aggregate_checkpoint_rows
                             WHERE app=$1 AND tbl=$2 AND ns=$3 AND key_hash=$4
                               AND part<$5 AND digest IS NOT NULL",
                        )
                        .bind(app)
                        .bind(&backend.table)
                        .bind(name)
                        .bind(&hash)
                        .bind(i32::try_from(bytes.len().div_ceil(PART))?)
                        .fetch_all(&mut *conn)
                        .await?
                        .into_iter()
                        .collect()
                    } else {
                        BTreeMap::new()
                    };
                    for part in bytes.chunks(PART) {
                        let index = length;
                        length += 1;
                        if old
                            .get(&index)
                            .is_some_and(|digest| digest[..] == Sha256::digest(part)[..])
                        {
                            continue;
                        }
                        fragments.keys.push(hash.clone());
                        fragments.indices.push(index);
                        fragments.values.push(part.to_vec());
                        fragments.bytes += part.len();
                        payload_bytes += part.len();
                        if fragments.bytes >= PAGE_BYTES {
                            fragments.flush(conn, app, &backend.table, name).await?;
                        }
                    }
                }
                hashes.push(hash);
                lengths.push(length);
                changed += 1;
            }
            fragments.flush(conn, app, &backend.table, name).await?;
            if !base {
                sqlx::query(
                    "DELETE FROM aggregate_checkpoint_rows r
                     USING unnest($4::bytea[], $5::integer[]) AS k(h, n)
                     WHERE app=$1 AND tbl=$2 AND ns=$3 AND r.key_hash=k.h AND r.part>=k.n",
                )
                .bind(app)
                .bind(&backend.table)
                .bind(name)
                .bind(hashes)
                .bind(lengths)
                .execute(&mut *conn)
                .await?;
            }
        }
        tracing::info!(table=%backend.table,namespace=%name,changed_keys=changed,payload_bytes,"checkpoint namespace written");
    }
    namespaces.sort_unstable_by(|a, b| a.name.cmp(&b.name));
    let catalog = serde_json::to_string(&Catalog {
        format: 1,
        mark: store.next_version,
        meta: store.meta.clone(),
        namespaces,
    })?;
    sqlx::query(
        "INSERT INTO aggregate_checkpoint_catalog VALUES($1,$2,$3::text::jsonb)
         ON CONFLICT(app,tbl) DO UPDATE SET catalog=excluded.catalog
         WHERE aggregate_checkpoint_catalog.catalog IS DISTINCT FROM excluded.catalog",
    )
    .bind(app)
    .bind(&backend.table)
    .bind(catalog)
    .execute(conn)
    .await?;
    Ok(())
}

#[derive(Default)]
struct Fragments {
    keys: Vec<Vec<u8>>,
    indices: Vec<i32>,
    values: Vec<Vec<u8>>,
    bytes: usize,
}
impl Fragments {
    async fn flush(
        &mut self,
        conn: &mut PgConnection,
        app: &str,
        table: &str,
        ns: &str,
    ) -> anyhow::Result<()> {
        if self.keys.is_empty() {
            return Ok(());
        }
        sqlx::query(
            "INSERT INTO aggregate_checkpoint_rows(app,tbl,ns,key_hash,part,payload)
             SELECT $1,$2,$3,* FROM unnest($4::bytea[], $5::integer[], $6::bytea[])
             ON CONFLICT(app,tbl,ns,key_hash,part) DO UPDATE SET payload=excluded.payload
             WHERE aggregate_checkpoint_rows.payload IS DISTINCT FROM excluded.payload",
        )
        .bind(app)
        .bind(table)
        .bind(ns)
        .bind(&self.keys)
        .bind(&self.indices)
        .bind(&self.values)
        .execute(conn)
        .await?;
        self.keys.clear();
        self.indices.clear();
        self.values.clear();
        self.bytes = 0;
        Ok(())
    }
}
