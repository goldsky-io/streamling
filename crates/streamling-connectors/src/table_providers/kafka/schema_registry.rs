use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use dashmap::DashMap;
use futures::future::try_join_all;
use schema_registry_converter::async_impl::schema_registry::{
    SrSettings, get_all_versions, perform_sr_call,
};
use schema_registry_converter::error::SRCError;
use schema_registry_converter::schema_registry_common::SrCall;
use streamling_core::error::StreamlingError;
use streamling_core::retry::retry_if_retriable_until_cancelled;
use streamling_core::streamling_err;
use tokio::sync::OnceCell;

/// `(schema_id -> subject-local version)` map for a single subject.
type IdToVersionMap = Arc<HashMap<u32, u32>>;

/// Per-subject cache slot. The `OnceCell` doubles as a single-flight primitive so concurrent
/// callers that miss for the same subject share one HTTP fetch instead of stampeding the registry.
type SubjectCacheSlot = Arc<OnceCell<IdToVersionMap>>;

/// How long a writer id confirmed absent stays memoized before the next message re-reads the
/// subject. Bounds how long a re-registered (restored) version is decoded with the stale reader.
const ABSENT_WRITER_TTL: Duration = Duration::from_secs(300);

/// Read-only wrapper over the schema registry that resolves a `(subject, schema_id)` pair to its
/// subject-local version number. Used to decide whether a writer schema is newer than a reader
/// schema for the same subject, without depending on monotonically-increasing global IDs.
///
/// The cache holds the subject's *active* versions. It goes stale two ways: a schema registered
/// after it populated (new id, missing), and a version soft-deleted after it populated (id still
/// cached). [`Self::refreshed_version_for_id`] re-reads the active list for the first case.
pub struct SubjectVersionsClient {
    settings: SrSettings,
    cache: DashMap<String, SubjectCacheSlot>,
    /// `(subject, id)` pairs confirmed absent from the active list after a fresh fetch, with the
    /// fetch time. Saves a re-fetch per message for a soft-deleted id; expires after
    /// `absent_ttl` so a restored version is picked up as ahead.
    absent_after_refresh: DashMap<(String, u32), Instant>,
    absent_ttl: Duration,
}

impl SubjectVersionsClient {
    pub fn new(settings: SrSettings) -> Self {
        Self {
            settings,
            cache: DashMap::new(),
            absent_after_refresh: DashMap::new(),
            absent_ttl: ABSENT_WRITER_TTL,
        }
    }

    /// Returns the subject-local version for a schema id from the cached active list, or
    /// `Ok(None)` when the id is not in it.
    pub async fn version_for_id(
        &self,
        subject: &str,
        id: u32,
    ) -> streamling_core::error::Result<Option<u32>> {
        let cell = if let Some(slot) = self.cache.get(subject) {
            slot.clone()
        } else {
            self.cache.entry(subject.to_owned()).or_default().clone()
        };

        let map = cell
            .get_or_try_init(|| async { Self::fetch_subject_map(&self.settings, subject).await })
            .await?;

        Ok(map.get(&id).copied())
    }

    /// Re-reads the subject's active versions, replaces the cached map, and looks `id` up in it.
    /// `Ok(None)` means the id is not an active version of this subject even now (soft-deleted,
    /// or registered under another subject), so a restart's `latest` lookup cannot reach it.
    pub async fn refreshed_version_for_id(
        &self,
        subject: &str,
        id: u32,
    ) -> streamling_core::error::Result<Option<u32>> {
        let key = (subject.to_owned(), id);
        if self
            .absent_after_refresh
            .get(&key)
            .is_some_and(|at| at.elapsed() < self.absent_ttl)
        {
            return Ok(None);
        }
        let map = Self::fetch_subject_map(&self.settings, subject).await?;
        let version = map.get(&id).copied();
        self.cache
            .insert(subject.to_owned(), Arc::new(OnceCell::new_with(Some(map))));
        if version.is_none() {
            if self
                .absent_after_refresh
                .insert(key, Instant::now())
                .is_none()
            {
                tracing::warn!(
                    subject,
                    writer_schema_id = id,
                    "writer schema id is not an active version of the subject (soft-deleted or \
                     registered under another subject); decoding it against the reader schema. \
                     Logged once per subject and id."
                );
            }
        } else {
            self.absent_after_refresh.remove(&key);
        }
        Ok(version)
    }

    async fn fetch_subject_map(
        settings: &SrSettings,
        subject: &str,
    ) -> streamling_core::error::Result<IdToVersionMap> {
        let versions = retry_registry_call(
            format!("schema-registry get_all_versions(subject='{subject}')"),
            || get_all_versions(settings, subject.to_owned()),
        )
        .await?;

        // Fetch all (id, version) pairs concurrently; with N versions this becomes one round-trip
        // bound by the slowest call instead of N sequential round-trips. Each per-version call is
        // independently retried so a single transient blip doesn't fail the whole batch.
        let raw_schemas = try_join_all(versions.iter().map(|&version| {
            retry_registry_call(
                format!(
                    "schema-registry get_by_subject_and_version(subject='{subject}', version={version})"
                ),
                move || perform_sr_call(settings, SrCall::GetBySubjectAndVersion(subject, version)),
            )
        }))
        .await?;

        let mut map = HashMap::with_capacity(raw_schemas.len());
        for raw in raw_schemas {
            if let (Some(id), Some(v)) = (raw.id, raw.version) {
                map.insert(id, v);
            }
        }
        Ok(Arc::new(map))
    }

    /// Pre-populate the cache for a subject. For tests; bypasses HTTP entirely.
    #[cfg(test)]
    pub fn with_seeded(subject: impl Into<String>, id_to_version: HashMap<u32, u32>) -> Self {
        let cell: SubjectCacheSlot = Arc::new(OnceCell::new());
        cell.set(Arc::new(id_to_version)).ok();
        let cache = DashMap::new();
        cache.insert(subject.into(), cell);
        Self {
            // any url; we never call out to it because the cell is pre-populated.
            settings: SrSettings::new("http://test.invalid".to_string()),
            cache,
            absent_after_refresh: DashMap::new(),
            absent_ttl: ABSENT_WRITER_TTL,
        }
    }
}

/// Run a schema-registry call through `streamling_core::retry::retry_if_retriable`, preserving
/// `SRCError`'s own `retriable` flag (which the crate already sets for HTTP-layer failures and
/// clears for non-retryable cases like parse errors). The retry helper applies exponential
/// backoff with jitter and stops as soon as a non-retriable error surfaces.
pub(crate) async fn retry_registry_call<F, Fut, T>(
    op_name: String,
    op: F,
) -> streamling_core::error::Result<T>
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = std::result::Result<T, SRCError>>,
{
    let shutdown = streamling_core::shutdown::subscribe();
    retry_registry_call_cancellable(op_name, op, shutdown).await
}

/// [`retry_registry_call`] with an explicit shutdown watch (unit-testable without flipping the
/// process-global signal). A registry outage used to retry transient errors forever — at startup
/// that wait is reached before any shutdown handling exists, so SIGTERM had no effect. Retries now stop between attempts once shutdown is
/// requested; the last transient error is surfaced to the caller.
pub(crate) async fn retry_registry_call_cancellable<F, Fut, T>(
    op_name: String,
    op: F,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> streamling_core::error::Result<T>
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = std::result::Result<T, SRCError>>,
{
    retry_if_retriable_until_cancelled(
        || async {
            op().await.map_err(|e| {
                if e.retriable {
                    StreamlingError::retriable_with_cause(op_name.clone(), e)
                } else {
                    streamling_err!("{}: {}", op_name, e)
                }
            })
        },
        &op_name,
        &mut shutdown,
    )
    .await
}

/// Returns true when restarting would fetch a reader schema at least as new as the writer, i.e.
/// the writer is a later *active* version of the same subject than the reader.
///
/// Compares the writer's and reader's *subject-local versions* (not the global schema IDs), which
/// works correctly regardless of whether the registry assigns monotonically increasing IDs.
///
/// Unknown-id handling follows the *signal vs noise* split:
///
/// - *Writer id missing from the cache* re-reads the subject's active versions. Found → compare
///   versions (registered after the cache populated). Still missing → the writer version was
///   soft-deleted or lives under another subject; a restart refetches the same `latest` and hits
///   the same message forever, so return `Ok(false)` and let Avro resolution decode it.
/// - *Reader id missing* is registry weirdness (subject recreated, soft-delete, partial response).
///   It says nothing about the message itself, and the reader schema bytes are still cached
///   locally. Return `Ok(false)` so the caller falls through to Avro resolution against the cached
///   reader schema.
pub async fn is_writer_schema_ahead(
    versions_client: &SubjectVersionsClient,
    subject: &str,
    writer_schema_id: u32,
    reader_schema_id: u32,
) -> streamling_core::error::Result<bool> {
    if writer_schema_id == reader_schema_id {
        return Ok(false);
    }
    let writer_v = match versions_client
        .version_for_id(subject, writer_schema_id)
        .await?
    {
        Some(v) => v,
        None => match versions_client
            .refreshed_version_for_id(subject, writer_schema_id)
            .await?
        {
            Some(v) => v,
            None => return Ok(false),
        },
    };
    let reader_v = match versions_client
        .version_for_id(subject, reader_schema_id)
        .await?
    {
        Some(v) => v,
        None => {
            tracing::warn!(
                subject,
                reader_schema_id,
                writer_schema_id,
                "reader schema id not found in subject version list — falling through to Avro \
                 resolution against the cached reader schema. Registry state may be inconsistent \
                 (subject recreated, soft-deleted, or partial /versions response)."
            );
            return Ok(false);
        }
    };
    Ok(writer_v > reader_v)
}

/// Rewrites the schema ID in a Confluent wire-format payload using a writer-id → override-id map.
///
/// Confluent wire format:
/// - Byte 0: Magic byte (0x00)
/// - Bytes 1-4: Schema ID (big-endian u32)
/// - Bytes 5+: Avro binary payload
///
/// Returns `Some(patched_bytes)` when the payload's writer schema ID is a key in `overrides`;
/// `None` otherwise (empty map, missing magic byte, payload shorter than 5 bytes, or writer id
/// not in the map).
pub fn patch_schema_id_with_overrides(
    bytes: Option<&[u8]>,
    overrides: &HashMap<u32, u32>,
) -> Option<Vec<u8>> {
    if overrides.is_empty() {
        return None;
    }
    let b = bytes?;
    if b.len() < 5 || b[0] != 0 {
        tracing::debug!(
            bytes_len = b.len(),
            magic_byte = b.first().copied(),
            "patch_schema_id_with_overrides: invalid format (too short or wrong magic byte)"
        );
        return None;
    }
    let id = u32::from_be_bytes([b[1], b[2], b[3], b[4]]);
    let &to_id = overrides.get(&id)?;
    let mut patched = b.to_vec();
    patched[1..5].copy_from_slice(&to_id.to_be_bytes());
    tracing::debug!(
        from_id = id,
        to_id,
        bytes_len = b.len(),
        "patch_schema_id_with_overrides: patched schema ID via overrides map"
    );
    Some(patched)
}

#[cfg(test)]
mod tests {
    use super::*;
    use apache_avro::types::Value;
    use mockito::Server;

    fn mk_settings(server: &Server) -> SrSettings {
        SrSettings::new(server.url())
    }

    fn version_response(id: u32, version: u32, subject: &str) -> String {
        format!(r#"{{"subject":"{subject}","id":{id},"version":{version},"schema":"\"string\""}}"#)
    }

    #[tokio::test]
    async fn version_for_id_returns_version_and_caches() {
        let mut server = Server::new_async().await;
        let subject = "topic-value";

        let m_versions = server
            .mock("GET", format!("/subjects/{subject}/versions").as_str())
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body("[1,2]")
            .expect(1)
            .create_async()
            .await;

        let m_v1 = server
            .mock("GET", format!("/subjects/{subject}/versions/1").as_str())
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(version_response(100, 1, subject))
            .expect(1)
            .create_async()
            .await;

        let m_v2 = server
            .mock("GET", format!("/subjects/{subject}/versions/2").as_str())
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(version_response(200, 2, subject))
            .expect(1)
            .create_async()
            .await;

        let client = SubjectVersionsClient::new(mk_settings(&server));

        assert_eq!(
            client.version_for_id(subject, 100).await.unwrap().unwrap(),
            1
        );
        assert_eq!(
            client.version_for_id(subject, 200).await.unwrap().unwrap(),
            2
        );
        // Repeat — cache hit, no additional HTTP.
        assert_eq!(
            client.version_for_id(subject, 100).await.unwrap().unwrap(),
            1
        );
        assert_eq!(
            client.version_for_id(subject, 200).await.unwrap().unwrap(),
            2
        );

        m_versions.assert_async().await;
        m_v1.assert_async().await;
        m_v2.assert_async().await;
    }

    #[tokio::test]
    async fn version_for_id_handles_non_monotonic_ids() {
        // Versions are sequential (1, 2, 3) but ids deliberately out of order.
        let mut server = Server::new_async().await;
        let subject = "topic-value";

        server
            .mock("GET", format!("/subjects/{subject}/versions").as_str())
            .with_status(200)
            .with_body("[1,2,3]")
            .create_async()
            .await;
        server
            .mock("GET", format!("/subjects/{subject}/versions/1").as_str())
            .with_status(200)
            .with_body(version_response(500, 1, subject))
            .create_async()
            .await;
        server
            .mock("GET", format!("/subjects/{subject}/versions/2").as_str())
            .with_status(200)
            .with_body(version_response(100, 2, subject))
            .create_async()
            .await;
        server
            .mock("GET", format!("/subjects/{subject}/versions/3").as_str())
            .with_status(200)
            .with_body(version_response(700, 3, subject))
            .create_async()
            .await;

        let client = SubjectVersionsClient::new(mk_settings(&server));
        assert_eq!(
            client.version_for_id(subject, 500).await.unwrap().unwrap(),
            1
        );
        assert_eq!(
            client.version_for_id(subject, 100).await.unwrap().unwrap(),
            2
        );
        assert_eq!(
            client.version_for_id(subject, 700).await.unwrap().unwrap(),
            3
        );
    }

    #[tokio::test]
    async fn version_for_id_returns_error_for_unknown_id() {
        let mut server = Server::new_async().await;
        let subject = "topic-value";

        server
            .mock("GET", format!("/subjects/{subject}/versions").as_str())
            .with_status(200)
            .with_body("[1]")
            .create_async()
            .await;
        server
            .mock("GET", format!("/subjects/{subject}/versions/1").as_str())
            .with_status(200)
            .with_body(version_response(100, 1, subject))
            .create_async()
            .await;

        let client = SubjectVersionsClient::new(mk_settings(&server));
        // Unknown id → Ok(None); the caller decides what to do (see is_writer_schema_ahead).
        assert_eq!(client.version_for_id(subject, 999).await.unwrap(), None);
    }

    /// Mocks an active version list where version `n` (1-based) has id `ids[n-1]`.
    async fn mock_active_versions(
        server: &mut Server,
        subject: &str,
        ids: &[u32],
        hits: usize,
    ) -> mockito::Mock {
        let list: Vec<String> = (1..=ids.len()).map(|v| v.to_string()).collect();
        let versions = server
            .mock("GET", format!("/subjects/{subject}/versions").as_str())
            .with_status(200)
            .with_body(format!("[{}]", list.join(",")))
            .expect(hits)
            .create_async()
            .await;
        for (i, id) in ids.iter().enumerate() {
            let v = (i + 1) as u32;
            server
                .mock("GET", format!("/subjects/{subject}/versions/{v}").as_str())
                .with_status(200)
                .with_body(version_response(*id, v, subject))
                .create_async()
                .await;
        }
        versions
    }

    #[tokio::test]
    async fn is_writer_schema_ahead_treats_newly_registered_writer_as_ahead() {
        // Cache knows only the reader; the writer was registered afterwards. The refresh finds it
        // at a later version, so the consumer must fail fast and refetch.
        let mut server = Server::new_async().await;
        let subject = "topic-value";
        let m = mock_active_versions(&mut server, subject, &[100, 999], 1).await;
        let client = SubjectVersionsClient::new(mk_settings(&server));
        client.cache.insert(
            subject.into(),
            Arc::new(OnceCell::new_with(Some(Arc::new(HashMap::from([(
                100, 1,
            )]))))),
        );

        let ahead = is_writer_schema_ahead(&client, subject, 999, 100)
            .await
            .unwrap();
        assert!(
            ahead,
            "writer registered after the cache populated should be ahead"
        );
        m.assert_async().await;
    }

    #[tokio::test]
    async fn is_writer_schema_ahead_falls_through_on_soft_deleted_writer() {
        // lyra-mainnet.raw.receipt_transactions_v2-value: v1=724, v2=859 active, v3=6217
        // soft-deleted while messages framed with 6217 stayed in the topic. Treating 6217 as
        // ahead restarted the pod forever, since `latest` stays 859.
        let mut server = Server::new_async().await;
        let subject = "lyra-value";
        // One fetch to populate, one refresh; later messages hit neither.
        let m = mock_active_versions(&mut server, subject, &[724, 859], 2).await;
        let client = SubjectVersionsClient::new(mk_settings(&server));

        for _ in 0..3 {
            let ahead = is_writer_schema_ahead(&client, subject, 6217, 859)
                .await
                .unwrap();
            assert!(
                !ahead,
                "soft-deleted writer must fall through to Avro resolution"
            );
        }
        m.assert_async().await;
    }

    #[tokio::test]
    async fn is_writer_schema_ahead_detects_restored_writer_after_absent_ttl() {
        // Re-registering a soft-deleted schema adds a new version with the same global id. Once
        // the absent memo expires, the restored writer must be ahead so the pod refetches it as
        // the reader instead of silently dropping its fields.
        let mut server = Server::new_async().await;
        let subject = "lyra-value";
        let before = mock_active_versions(&mut server, subject, &[724, 859], 2).await;
        let mut client = SubjectVersionsClient::new(mk_settings(&server));
        client.absent_ttl = Duration::ZERO;

        assert!(
            !is_writer_schema_ahead(&client, subject, 6217, 859)
                .await
                .unwrap()
        );
        before.assert_async().await;
        before.remove_async().await;

        let after = mock_active_versions(&mut server, subject, &[724, 859, 6217], 1).await;
        assert!(
            is_writer_schema_ahead(&client, subject, 6217, 859)
                .await
                .unwrap(),
            "restored writer at v3 must be ahead of reader v2 once the memo expires"
        );
        after.assert_async().await;
    }

    #[tokio::test]
    async fn is_writer_schema_ahead_falls_through_on_unknown_reader() {
        // Reader id missing is registry-state noise, not a message-level signal. We don't crash
        // the pod over it — return Ok(false) so the caller proceeds to Avro resolution against
        // the cached reader schema bytes.
        let mut id_to_version = HashMap::new();
        id_to_version.insert(999u32, 5u32);
        let client = SubjectVersionsClient::with_seeded("topic-value", id_to_version);

        let ahead = is_writer_schema_ahead(&client, "topic-value", 999, 100)
            .await
            .unwrap();
        assert!(
            !ahead,
            "unknown reader id should fall through to Avro resolution, not be treated as ahead"
        );
    }

    #[tokio::test]
    async fn retry_registry_call_does_not_retry_non_retriable_errors() {
        // 500 from /subjects/{subject}/versions makes reqwest succeed with a non-JSON body, which
        // SRCError classifies as non-retriable (it's a parse failure, not a transport blip). The
        // wrapper must surface the error after exactly one attempt — no infinite retry loop.
        let mut server = Server::new_async().await;
        let subject = "topic-value";

        let m = server
            .mock("GET", format!("/subjects/{subject}/versions").as_str())
            .with_status(500)
            .with_body("upstream blip")
            .expect(1)
            .create_async()
            .await;

        let client = SubjectVersionsClient::new(mk_settings(&server));
        let err = client.version_for_id(subject, 100).await.unwrap_err();
        assert!(
            err.to_string()
                .contains("could not parse to list of versions"),
            "expected SRCError parse-failure message, got: {err}"
        );

        m.assert_async().await;
    }

    #[tokio::test]
    async fn retry_registry_call_retries_on_retriable_srcerror() {
        // Drive `retry_registry_call` directly with a fake SRCError that is *retriable*. This
        // mirrors what happens in production when the schema_registry_converter crate returns a
        // network-layer failure: SRCError::retryable_with_cause sets retriable=true.
        use std::sync::Arc;
        use std::sync::atomic::{AtomicU32, Ordering};

        let attempts = Arc::new(AtomicU32::new(0));
        let attempts_clone = attempts.clone();

        let result: streamling_core::error::Result<u32> =
            retry_registry_call("test_op".to_string(), move || {
                let attempts = attempts_clone.clone();
                async move {
                    let n = attempts.fetch_add(1, Ordering::SeqCst);
                    if n < 2 {
                        Err(SRCError::retryable_with_cause(
                            "transient",
                            "fake network blip",
                        ))
                    } else {
                        Ok(42u32)
                    }
                }
            })
            .await;

        assert_eq!(result.unwrap(), 42);
        assert_eq!(
            attempts.load(Ordering::SeqCst),
            3,
            "expected 2 retries before success"
        );
    }

    #[tokio::test]
    async fn retry_registry_call_gives_up_on_shutdown() {
        // Regression: a down registry kept
        // retrying transient errors forever — at startup that loop is reached
        // before any shutdown handling exists, so SIGTERM had no effect. With
        // shutdown requested the first attempt still runs, but the transient
        // failure is surfaced instead of retried indefinitely.
        use std::sync::Arc;
        use std::sync::atomic::{AtomicU32, Ordering};

        let attempts = Arc::new(AtomicU32::new(0));
        let attempts_clone = attempts.clone();
        let (_tx, shutdown_rx) = tokio::sync::watch::channel(true);

        let result: streamling_core::error::Result<u32> = retry_registry_call_cancellable(
            "test_op".to_string(),
            move || {
                let attempts = attempts_clone.clone();
                async move {
                    attempts.fetch_add(1, Ordering::SeqCst);
                    Err(SRCError::retryable_with_cause(
                        "transient",
                        "fake network blip",
                    ))
                }
            },
            shutdown_rx,
        )
        .await;

        assert!(
            result.is_err(),
            "shutdown must stop the retry loop and surface the failure"
        );
        assert_eq!(
            attempts.load(Ordering::SeqCst),
            1,
            "the first attempt runs; the re-try loop is what shutdown cuts"
        );
    }

    #[tokio::test]
    async fn with_seeded_bypasses_http() {
        let mut id_to_version = HashMap::new();
        id_to_version.insert(1293, 2);
        id_to_version.insert(4605, 5);
        let client = SubjectVersionsClient::with_seeded("topic-value", id_to_version);

        assert_eq!(
            client
                .version_for_id("topic-value", 1293)
                .await
                .unwrap()
                .unwrap(),
            2
        );
        assert_eq!(
            client
                .version_for_id("topic-value", 4605)
                .await
                .unwrap()
                .unwrap(),
            5
        );
    }

    fn make_payload(schema_id: u32) -> Vec<u8> {
        let mut bytes = vec![0x00];
        bytes.extend_from_slice(&schema_id.to_be_bytes());
        bytes.extend_from_slice(&[0xAA, 0xBB, 0xCC]);
        bytes
    }

    fn read_schema_id(bytes: &[u8]) -> u32 {
        u32::from_be_bytes([bytes[1], bytes[2], bytes[3], bytes[4]])
    }

    #[test]
    fn patch_schema_id_with_overrides_empty_map_returns_none() {
        let payload = make_payload(10);
        let overrides: HashMap<u32, u32> = HashMap::new();
        assert!(patch_schema_id_with_overrides(Some(&payload), &overrides).is_none());
    }

    #[test]
    fn patch_schema_id_with_overrides_patches_when_id_matches() {
        let payload = make_payload(10);
        let overrides: HashMap<u32, u32> = [(10, 20)].into_iter().collect();
        let patched = patch_schema_id_with_overrides(Some(&payload), &overrides).unwrap();
        assert_eq!(read_schema_id(&patched), 20);
        assert_eq!(&patched[5..], &payload[5..]);
    }

    #[test]
    fn patch_schema_id_with_overrides_multiple_entries() {
        let overrides: HashMap<u32, u32> = [(1, 100), (2, 200), (3, 300)].into_iter().collect();
        for (from, to) in [(1u32, 100u32), (2, 200), (3, 300)] {
            let payload = make_payload(from);
            let patched = patch_schema_id_with_overrides(Some(&payload), &overrides).unwrap();
            assert_eq!(read_schema_id(&patched), to);
        }
    }

    #[test]
    fn patch_schema_id_with_overrides_returns_none_when_id_not_in_map() {
        let payload = make_payload(999);
        let overrides: HashMap<u32, u32> = [(10, 20)].into_iter().collect();
        assert!(patch_schema_id_with_overrides(Some(&payload), &overrides).is_none());
    }

    #[test]
    fn patch_schema_id_with_overrides_rejects_short_payload() {
        let short = vec![0x00, 0x00, 0x00];
        let overrides: HashMap<u32, u32> = [(0, 1)].into_iter().collect();
        assert!(patch_schema_id_with_overrides(Some(&short), &overrides).is_none());
    }

    #[test]
    fn patch_schema_id_with_overrides_rejects_wrong_magic_byte() {
        let mut payload = make_payload(10);
        payload[0] = 0x01;
        let overrides: HashMap<u32, u32> = [(10, 20)].into_iter().collect();
        assert!(patch_schema_id_with_overrides(Some(&payload), &overrides).is_none());
    }

    #[test]
    fn patch_schema_id_with_overrides_handles_none_input() {
        let overrides: HashMap<u32, u32> = [(1, 2)].into_iter().collect();
        assert!(patch_schema_id_with_overrides(None, &overrides).is_none());
    }

    /// Integration tests for patch_schema_id with mocked schema registry
    mod patch_schema_id_integration {
        use super::*;
        use schema_registry_converter::async_impl::avro::AvroDecoder;
        use std::sync::atomic::{AtomicU32, Ordering};

        // Use a counter to generate unique schema IDs for each test
        // This avoids cache conflicts since schema_registry_converter caches by schema ID
        static SCHEMA_ID_COUNTER: AtomicU32 = AtomicU32::new(100_000);

        fn next_unique_schema_id() -> u32 {
            SCHEMA_ID_COUNTER.fetch_add(1, Ordering::SeqCst)
        }

        /// Load a test schema from the testdata/avro-schema directory
        fn load_test_schema(filename: &str) -> String {
            let path = format!(
                "{}/testdata/avro-schema/{}",
                env!("CARGO_MANIFEST_DIR"),
                filename
            );
            std::fs::read_to_string(&path)
                .unwrap_or_else(|e| panic!("Failed to load schema from {}: {}", path, e))
        }

        /// Load a binary payload from the testdata/avro-payload directory
        fn load_test_payload(filename: &str) -> Vec<u8> {
            let path = format!(
                "{}/testdata/avro-payload/{}",
                env!("CARGO_MANIFEST_DIR"),
                filename
            );
            std::fs::read(&path)
                .unwrap_or_else(|e| panic!("Failed to load payload from {}: {}", path, e))
        }

        /// Shared helper to decode and verify a payload with schema ID patching
        async fn decode_and_verify_payload(
            payload_file: &str,
            schema_file: &str,
            original_schema_id: u32,
        ) {
            let mut server = mockito::Server::new_async().await;

            // Use a unique target schema ID to avoid cache conflicts
            let target_schema_id = next_unique_schema_id();

            let schema = load_test_schema(schema_file);
            let response_body = serde_json::json!({
                "id": target_schema_id,
                "schema": schema
            });

            let mock_target = server
                .mock(
                    "GET",
                    format!("/schemas/ids/{}?deleted=true", target_schema_id).as_str(),
                )
                .with_status(200)
                .with_header("content-type", "application/vnd.schemaregistry.v1+json")
                .with_body(serde_json::to_string(&response_body).unwrap())
                .expect_at_least(1)
                .create_async()
                .await;

            let sr_settings = SrSettings::new(server.url());
            let decoder = AvroDecoder::new(sr_settings);

            // Load real payload
            let payload = load_test_payload(payload_file);

            // Verify the payload has the expected schema ID
            let actual_id = u32::from_be_bytes([payload[1], payload[2], payload[3], payload[4]]);
            assert_eq!(
                actual_id, original_schema_id,
                "Payload {} should have schema ID {}",
                payload_file, original_schema_id
            );

            // Patch the schema ID to target
            let overrides: HashMap<u32, u32> = [(original_schema_id, target_schema_id)]
                .into_iter()
                .collect();
            let patched = patch_schema_id_with_overrides(Some(&payload), &overrides);
            assert!(
                patched.is_some(),
                "Schema ID {} should be patched for {}",
                original_schema_id,
                payload_file
            );
            let patched_payload = patched.unwrap();

            // Verify the patched schema ID
            let patched_id = u32::from_be_bytes([
                patched_payload[1],
                patched_payload[2],
                patched_payload[3],
                patched_payload[4],
            ]);
            assert_eq!(patched_id, target_schema_id);

            // Decode the patched payload
            let decoded = decoder
                .decode_with_schema(Some(&patched_payload))
                .await
                .unwrap_or_else(|e| panic!("Decoding {} should succeed: {:?}", payload_file, e))
                .unwrap_or_else(|| panic!("Decoded value for {} should not be None", payload_file));

            assert_eq!(decoded.schema.id, target_schema_id);

            if let Value::Union(_, inner) = decoded.value {
                if let Value::Record(fields) = *inner {
                    let field_names: Vec<&str> =
                        fields.iter().map(|(name, _)| name.as_str()).collect();
                    assert!(
                        field_names.contains(&"id"),
                        "{} should have 'id' field",
                        payload_file
                    );
                    assert!(
                        field_names.contains(&"block_number"),
                        "{} should have 'block_number' field",
                        payload_file
                    );
                    assert!(
                        field_names.contains(&"transaction_hash"),
                        "{} should have 'transaction_hash' field",
                        payload_file
                    );
                } else {
                    panic!("Expected Record inside Union for {}", payload_file);
                }
            } else {
                panic!("Expected Union value for {}", payload_file);
            }

            mock_target.assert_async().await;
        }

        #[tokio::test]
        async fn test_decode_real_payload_v1_1271() {
            for payload_file in [
                "arbitrum-one.raw.traces-1271.bin",
                "arbitrum-one.raw.traces-1271-p0-o366.bin",
            ] {
                decode_and_verify_payload(payload_file, "traces-value-v1-1271.json", 1271).await;
            }
        }

        #[tokio::test]
        async fn test_decode_real_payload_v2_1293() {
            decode_and_verify_payload(
                "arbitrum-one.raw.traces-1293.bin",
                "traces-value-v5-4605.json",
                1293,
            )
            .await;
        }
    }
}
