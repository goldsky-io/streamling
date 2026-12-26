//! Coordinator-owned recovery state. One fenced Postgres transaction updates
//! changed fragments and the authoritative epoch. Sources own their positions.
use super::budget::Budget;
use super::page::{PAGE_BYTES, encode_page};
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

/// One fenced session stages all tables until the coordinator decides.
pub struct PipelineRecovery {
    budget: Arc<Budget>,
    app: String,
    conn: Mutex<Writer>,
    pub(in crate::table::in_memory) readers: PgPool,
    pub(super) read_epoch: std::sync::atomic::AtomicI64,
    tables: parking_lot::Mutex<BTreeMap<String, Arc<InMemoryBackend>>>,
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
            conn: Mutex::new(Writer {
                session: conn,
                epoch: None,
            }),
            readers,
            tables: Default::default(),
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

    /// Wake the host on an unrecoverable checkpoint error.
    pub fn fail(&self, message: String) {
        let _ = self.decision.send_replace(Err(message));
    }

    /// Observe errors even when no more markers reach the data plane.
    pub async fn failure(&self) -> String {
        let mut rx = self.decision.subscribe();
        let _ = rx.wait_for(|state| state.is_err()).await;
        rx.borrow().as_ref().expect_err("failed decision").clone()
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
        .fetch_optional(&mut conn.session)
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
                .fetch(&mut conn.session);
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

    /// Stage the aligned prefix before forwarding its marker. The read pool
    /// continues to see the prior epoch until all participants acknowledge.
    pub(crate) async fn prepare(&self, table: &str, epoch: u64) -> anyhow::Result<()> {
        let backend = self
            .tables
            .lock()
            .get(table)
            .cloned()
            .context("unknown recovery table")?;
        let mut store = backend.store.write().await;
        let mut conn = self.conn.lock().await;
        if epoch <= self.epoch()? || store.staged.as_ref().is_some_and(|(e, _)| *e >= epoch) {
            return Ok(());
        }
        let result = async {
            conn.begin_cut(epoch).await?;
            persist(&mut conn.session, &self.app, &backend, &mut store).await
        }
        .await;
        if let Err(error) = result {
            self.fail(format!("stage {table} at epoch {epoch}: {error:#}"));
            return Err(error);
        }
        store.staged = Some((
            epoch,
            DirtyKeys {
                since: Some(store.next_version),
                ..Default::default()
            },
        ));
        Ok(())
    }

    #[cfg(test)]
    pub(crate) async fn commit(&self, epoch: u64) -> anyhow::Result<()> {
        ensure!(
            self.commit_ready(epoch, &HashSet::new()).await?,
            "checkpoint superseded"
        );
        Ok(())
    }

    /// A terminal marker can overtake a timer while acknowledgements are
    /// in flight. Never publish a newer table under the earlier epoch.
    pub(crate) async fn commit_ready(
        &self,
        epoch: u64,
        live: &HashSet<String>,
    ) -> anyhow::Result<bool> {
        let tables = self.tables.lock().clone();
        let mut stores = Vec::new();
        for backend in tables.values() {
            stores.push((backend, backend.store.write().await));
        }
        let mut conn = self.conn.lock().await;
        let prior = self.epoch()?;
        if epoch <= prior {
            return Ok(true);
        }
        if conn.epoch.is_some_and(|pending| pending > epoch) {
            return Ok(false);
        }
        conn.begin_cut(epoch).await?;
        let tx = &mut conn.session;
        for (backend, store) in &mut stores {
            if store.staged.as_ref().is_none_or(|(e, _)| *e != epoch) {
                // A clean EOF removes a driver from the expected ACK set.
                // Its final rows then belong to every later checkpoint.
                ensure!(
                    !live.contains(&backend.table),
                    "table {} acknowledged epoch {epoch} without staging it",
                    backend.table
                );
                persist(tx, &self.app, backend, store).await?;
                store.staged = None;
            }
        }
        let updated =
            sqlx::query("UPDATE aggregate_checkpoint_head SET epoch=$1 WHERE app=$2 AND epoch=$3")
                .bind(i64::try_from(epoch)?)
                .bind(&self.app)
                .bind(i64::try_from(prior)?)
                .execute(&mut *tx)
                .await?;
        ensure!(updated.rows_affected() == 1, "checkpoint head changed");
        sqlx::query("COMMIT").execute(&mut *tx).await?;
        conn.epoch = None;
        drop(conn);
        for (_, store) in &mut stores {
            let later = store
                .staged
                .take()
                .map(|(_, keys)| keys)
                .unwrap_or_else(|| DirtyKeys {
                    since: Some(store.next_version),
                    ..Default::default()
                });
            for (name, namespace) in &mut store.namespaces {
                namespace.after_checkpoint(later.keys(name));
            }
            store.recovery = Some(later);
        }
        // Publish the epoch while still holding the table guards so cold
        // queries always check the head corresponding to their overlay.
        self.read_epoch
            .store(epoch.try_into()?, std::sync::atomic::Ordering::Release);
        drop(stores);
        self.budget.committed();
        self.budget.reclaim(false)?;
        let _ = self.decision.send_replace(Ok(epoch));
        Ok(true)
    }
}

// The transaction spans multiple marker callbacks. Dropping this dedicated
// connection on cancellation or failure rolls back an undecided checkpoint.
struct Writer {
    session: PgConnection,
    epoch: Option<u64>,
}

impl Writer {
    async fn begin_cut(&mut self, epoch: u64) -> anyhow::Result<()> {
        if self.epoch.is_none() {
            sqlx::query("BEGIN").execute(&mut self.session).await?;
        }
        // Record the highest marker before its first write. Even a cancelled
        // prepare must prevent an earlier ACK from publishing a partial cut.
        self.epoch = Some(self.epoch.unwrap_or_default().max(epoch));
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
