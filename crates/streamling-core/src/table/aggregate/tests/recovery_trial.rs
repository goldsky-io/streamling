//! Paired experiment. The plugin branch's run.sh supplies the SQL store.
use super::*;
use crate::table::in_memory::recovery::Image;
use sqlx::{Connection, PgConnection};
use std::time::Instant;
use uuid::Uuid;

struct Database {
    conn: PgConnection,
    schema: String,
}

impl Database {
    async fn connect() -> PgConnection {
        PgConnection::connect(&std::env::var("RECOVERY_TEST_DATABASE_URL").unwrap())
            .await
            .unwrap()
    }

    async fn new() -> Self {
        let mut conn = Self::connect().await;
        let schema = format!("trial_{}", Uuid::new_v4().simple());
        sqlx::query(&format!("CREATE SCHEMA {schema}"))
            .execute(&mut conn)
            .await
            .unwrap();
        sqlx::query(&format!("SET search_path TO {schema}"))
            .execute(&mut conn)
            .await
            .unwrap();
        let sql = std::fs::read_to_string(std::env::var("RECOVERY_STORE_SQL").unwrap()).unwrap();
        sqlx::raw_sql(&sql).execute(&mut conn).await.unwrap();
        Self { conn, schema }
    }

    async fn reconnect(&mut self) {
        self.conn = Self::connect().await;
        sqlx::query(&format!("SET search_path TO {}", self.schema))
            .execute(&mut self.conn)
            .await
            .unwrap();
    }

    async fn stage(
        &mut self,
        store: &str,
        id: &str,
        parent: Option<&str>,
        positions: &[usize],
        image: &str,
    ) -> sqlx::Result<()> {
        sqlx::query(
            "SELECT recovery_stage($1,$2::text::uuid,$3::text::uuid,$4::text::json,$5::text::json)",
        )
        .bind(store)
        .bind(id)
        .bind(parent)
        .bind(serde_json::to_string(positions).unwrap())
        .bind(image)
        .execute(&mut self.conn)
        .await?;
        Ok(())
    }

    async fn wal_bytes(&mut self) -> i64 {
        sqlx::query_scalar("SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'0/0')::bigint")
            .fetch_one(&mut self.conn)
            .await
            .unwrap()
    }

    async fn finalize(&mut self, store: &str, id: &str) -> sqlx::Result<()> {
        sqlx::query("SELECT recovery_finalize($1,$2::text::uuid)")
            .bind(store)
            .bind(id)
            .execute(&mut self.conn)
            .await?;
        Ok(())
    }

    async fn load(&mut self, store: &str) -> (Vec<usize>, Vec<Image>) {
        let chain: Vec<(String, String)> =
            sqlx::query_as("SELECT positions::text, image::text FROM recovery_read($1)")
                .bind(store)
                .fetch_all(&mut self.conn)
                .await
                .unwrap();
        let positions = serde_json::from_str(&chain.last().unwrap().0).unwrap();
        let images = chain
            .into_iter()
            .map(|(_, s)| serde_json::from_str(&s).unwrap())
            .collect();
        (positions, images)
    }

    async fn finish(self) {
        let mut conn = self.conn;
        sqlx::query(&format!("DROP SCHEMA {} CASCADE", self.schema))
            .execute(&mut conn)
            .await
            .unwrap();
    }
}

async fn fixture(db: Arc<InMemoryBackend>) -> Fixture {
    let fixture = Fixture::on_backend(
        Field::new("amount", DataType::Int64, true),
        Some("amount >= watermark(amount) - 60"),
        VersionRetention::Latest,
        db,
    )
    .await;
    fixture.register("SELECT address, sum(amount) AS total, count(*) AS n, avg(amount) AS mean FROM transfers GROUP BY address").await.unwrap();
    fixture.base.start().await.unwrap();
    fixture
}

async fn restore(db: &mut Database) -> (Vec<usize>, Fixture) {
    let (positions, chain) = db.load(BASE).await;
    let backend = InMemoryBackend::recover(BASE, MAX_DEAD_RATIO, &chain)
        .await
        .unwrap();
    (positions, fixture(Arc::new(backend)).await)
}

enum Event {
    Row(i64, i64),
    Marker(u64),
}

async fn through_marker(
    f: &Fixture,
    input: &mut tokio::sync::mpsc::Receiver<Event>,
    mut position: usize,
    epoch: u64,
) -> usize {
    while let Some(event) = input.recv().await {
        match event {
            Event::Row(id, amount) => {
                f.apply(&[(id, Some("shared"), Some(amount), "i")]).await;
                position += 1;
            }
            Event::Marker(e) => {
                assert_eq!(e, epoch);
                return position;
            }
        }
    }
    panic!("input ended before checkpoint marker")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the companion recovery_store SQL and disposable Postgres"]
async fn aligned_aggregate_restart() {
    let mut pg = Database::new().await;
    let backend = Arc::new(InMemoryBackend::with_recovery(BASE, MAX_DEAD_RATIO).unwrap());
    let f = fixture(backend.clone()).await;
    let labels: Vec<_> = (0..1024).map(|i| format!("group{i}")).collect();
    let seed: Vec<_> = (0..8192)
        .map(|i| {
            (
                i,
                Some(labels[i as usize % labels.len()].as_str()),
                Some(60),
                "i",
            )
        })
        .collect();
    f.apply(&seed).await;
    let started = Instant::now();
    let base = backend.freeze(false).unwrap();
    assert_eq!(base.changed_rows(), 8192 + 2 * 1024);
    let base_json = serde_json::to_string(&base).unwrap();
    let base_id = Uuid::new_v4().to_string();
    pg.stage(BASE, &base_id, None, &[8192, 0], &base_json)
        .await
        .unwrap();
    pg.finalize(BASE, &base_id).await.unwrap();
    eprintln!(
        "base rows={} bytes={} freeze_stage_finalize_ms={:.2}",
        base.changed_rows(),
        base_json.len(),
        started.elapsed().as_secs_f64() * 1000.0
    );

    let (a, mut fast) = tokio::sync::mpsc::channel(80);
    let (b, mut slow) = tokio::sync::mpsc::channel(80);
    for i in 0..64 {
        a.send(Event::Row(9000, 61 + i % 3)).await.unwrap();
        b.send(Event::Row(9001, 62 + i % 3)).await.unwrap();
    }
    a.send(Event::Marker(2)).await.unwrap();
    a.send(Event::Row(9000, 200)).await.unwrap(); // Would evict the whole base if admitted early.
    let (parked, wait) = tokio::sync::oneshot::channel();
    let (pa, pb) = tokio::join!(
        async {
            let pos = through_marker(&f, &mut fast, 8192, 2).await;
            parked.send(()).unwrap();
            pos
        },
        async {
            wait.await.unwrap();
            b.send(Event::Marker(2)).await.unwrap();
            through_marker(&f, &mut slow, 0, 2).await
        }
    );
    assert_eq!((pa, pb), (8256, 64));
    assert_eq!(f.ints(&["shared"], "total"), [Some(123)]);
    let started = Instant::now();
    let delta = backend.freeze(false).unwrap();
    assert_eq!(delta.changed_rows(), 4);
    let json = serde_json::to_string(&delta).unwrap();
    let freeze_ms = started.elapsed().as_secs_f64() * 1000.0;
    let delta_id = Uuid::new_v4().to_string();
    // Drop the connection with the stage transaction still open. The
    // generation must disappear, and the identical frozen bytes can be retried.
    sqlx::query("BEGIN").execute(&mut pg.conn).await.unwrap();
    pg.stage(BASE, &delta_id, Some(&base_id), &[pa, pb], &json)
        .await
        .unwrap();
    pg.reconnect().await;
    assert!(pg.finalize(BASE, &delta_id).await.is_err());
    let wal_start = pg.wal_bytes().await;
    let started = Instant::now();
    pg.stage(BASE, &delta_id, Some(&base_id), &[pa, pb], &json)
        .await
        .unwrap();
    let stage_ms = freeze_ms + started.elapsed().as_secs_f64() * 1000.0;
    let stage_wal = pg.wal_bytes().await - wal_start;
    pg.reconnect().await;
    pg.stage(BASE, &delta_id, Some(&base_id), &[pa, pb], &json)
        .await
        .unwrap();
    assert!(
        pg.stage(BASE, &delta_id, Some(&base_id), &[pa + 1, pb], &json)
            .await
            .is_err()
    );
    let alternate = Uuid::new_v4().to_string();
    pg.stage(BASE, &alternate, Some(&base_id), &[pa, pb], &json)
        .await
        .unwrap();
    let (old, old_fixture) = restore(&mut pg).await;
    assert_eq!(old, [8192, 0]);
    assert_eq!(
        old_fixture.ints(&["shared", "group0"], "n"),
        [None, Some(8)]
    );
    let wal_start = pg.wal_bytes().await;
    let started = Instant::now();
    pg.finalize(BASE, &delta_id).await.unwrap();
    let finalize_ms = started.elapsed().as_secs_f64() * 1000.0;
    let wal = stage_wal + pg.wal_bytes().await - wal_start;
    pg.reconnect().await;
    pg.finalize(BASE, &delta_id).await.unwrap();
    assert!(pg.finalize(BASE, &alternate).await.is_err());
    assert!(
        pg.stage(BASE, &alternate, Some(&base_id), &[pa, pb], &json)
            .await
            .is_err()
    );
    let started = Instant::now();
    let (positions, restarted) = restore(&mut pg).await;
    let restore_ms = started.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(positions, [pa, pb]);
    assert_eq!(restarted.floats(&["shared"], "mean"), [Some(61.5)]);
    assert_eq!(restarted.ints(&["shared"], "n"), [Some(2)]);
    eprintln!(
        "delta rows={} bytes={} wal_bytes={wal} freeze_stage_ms={stage_ms:.2} finalize_ms={finalize_ms:.2} restore_ms={restore_ms:.2}",
        delta.changed_rows(),
        json.len()
    );

    let wal_start = pg.wal_bytes().await;
    let started = Instant::now();
    let full = backend.freeze(true).unwrap();
    let full_json = serde_json::to_string(&full).unwrap();
    let compact = Uuid::new_v4().to_string();
    pg.stage(BASE, &compact, Some(&delta_id), &positions, &full_json)
        .await
        .unwrap();
    pg.finalize(BASE, &compact).await.unwrap();
    let full_ms = started.elapsed().as_secs_f64() * 1000.0;
    let wal = pg.wal_bytes().await - wal_start;
    eprintln!(
        "same_cut_full rows={} bytes={} wal_bytes={wal} freeze_stage_finalize_ms={full_ms:.2}",
        full.changed_rows(),
        full_json.len()
    );
    assert_eq!(pg.load(BASE).await.1.len(), 1);
    // Resume at exactly the two recorded offsets. Replacements, deletes and
    // watermark evictions exercise both the base rows and accumulator state.
    let Event::Row(id, amount) = fast.recv().await.unwrap() else {
        panic!("expected parked row")
    };
    for pipeline in [&f, &restarted] {
        pipeline
            .apply(&[(id, Some("shared"), Some(amount), "i")])
            .await;
        assert_eq!(
            pipeline.ints(&["shared", "group0"], "total"),
            [Some(200), None]
        );
        pipeline
            .apply(&[
                (9010, Some("late"), Some(62), "i"),
                (9000, Some("shared"), None, "d"),
            ])
            .await;
        assert_eq!(pipeline.ints(&["shared", "late"], "n"), [None, None]);
    }
    let deletes = backend.freeze(false).unwrap();
    assert!(deletes.changed_rows() >= 8192);
    let end = Uuid::new_v4().to_string();
    pg.stage(
        BASE,
        &end,
        Some(&compact),
        &[pa + 3, pb],
        &serde_json::to_string(&deletes).unwrap(),
    )
    .await
    .unwrap();
    pg.finalize(BASE, &end).await.unwrap();
    let (positions, last) = restore(&mut pg).await;
    assert_eq!(positions, [pa + 3, pb]);
    last.apply(&[(9050, Some("cold"), Some(61), "i")]).await;
    assert_eq!(
        last.ints(&["shared", "group0", "cold"], "n"),
        [None, None, None]
    );
    pg.finish().await;
}

// DEX trades here are append-only output rows. They are the high-cardinality
// counterexample to the hot aggregate trial above.
#[tokio::test]
#[ignore = "requires companion Postgres and the five native DEX fixture outputs"]
async fn dex_trade_rows_restart() {
    use crate::table::backend::NamespaceSpec;
    use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    let dir = std::path::PathBuf::from(std::env::var("RECOVERY_DEX_DIR").unwrap());
    let mut db = Database::new().await;
    let mut total = 0;
    for (store, expected) in [
        ("bsc-2.0.0", 29541),
        ("bsc-2.1.0", 7324),
        ("ethereum-2.0.0", 11213),
        ("base-2.0.0", 13256),
        ("arc_mainnet-2.0.0", 4994),
    ] {
        let file = std::fs::File::open(dir.join(format!("{store}.parquet"))).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(file)
            .unwrap()
            .with_batch_size(512)
            .build()
            .unwrap();
        let batches: Vec<_> = reader.collect::<std::result::Result<_, _>>().unwrap();
        let backend = InMemoryBackend::with_recovery(store, MAX_DEAD_RATIO).unwrap();
        let schema = batches[0].schema();
        assert_eq!(schema.fields().len(), 27);
        backend
            .create_namespace(&NamespaceSpec {
                name: "trades".into(),
                schema: schema.clone(),
                key: vec!["id".into()],
                range_column: None,
                versioned: false,
            })
            .await
            .unwrap();
        let idx = schema.index_of("id").unwrap();
        let empty = RecordBatch::new_empty(schema.clone())
            .project(&[idx])
            .unwrap();
        let mut parent = None;
        let mut pos = 0;
        let mut bytes = 0;
        let wal_start = db.wal_bytes().await;
        let started = Instant::now();
        for (i, batch) in batches.iter().enumerate() {
            let mut tx = backend.begin().await.unwrap();
            tx.write("trades", batch, &empty).await.unwrap();
            tx.commit().await.unwrap();
            pos += batch.num_rows();
            if (i + 1) % 8 == 0 || i + 1 == batches.len() {
                let image = backend.freeze(false).unwrap();
                let json = serde_json::to_string(&image).unwrap();
                bytes += json.len();
                let id = Uuid::new_v4().to_string();
                db.stage(store, &id, parent.as_deref(), &[pos], &json)
                    .await
                    .unwrap();
                db.finalize(store, &id).await.unwrap();
                parent = Some(id);
            }
        }
        let write_ms = started.elapsed().as_secs_f64() * 1000.0;
        let wal = db.wal_bytes().await - wal_start;
        drop(backend);
        db.reconnect().await;
        let started = Instant::now();
        let (position, chain) = db.load(store).await;
        let recovered = InMemoryBackend::recover(store, MAX_DEAD_RATIO, &chain)
            .await
            .unwrap();
        let restore_ms = started.elapsed().as_secs_f64() * 1000.0;
        assert_eq!(position, [expected]);
        let columns = (0..27).collect::<Vec<_>>();
        for batch in batches {
            let keys = batch.project(&[idx]).unwrap();
            let looked = recovered
                .lookup("trades", &keys, &columns, None)
                .await
                .unwrap();
            assert_eq!(looked.found.true_count(), batch.num_rows());
            assert_eq!(
                looked.rows.columns(),
                batch.columns(),
                "{store} recovered fields"
            );
        }
        assert_eq!(
            recovered.stats().await.unwrap()[0].live_rows,
            expected as u64
        );
        total += pos;
        eprintln!(
            "dex store={store} rows={pos} bytes={bytes} wal_bytes={wal} write_checkpoint_ms={write_ms:.2} restore_ms={restore_ms:.2}"
        );
    }
    assert_eq!(total, 66328);
    db.finish().await;
}
