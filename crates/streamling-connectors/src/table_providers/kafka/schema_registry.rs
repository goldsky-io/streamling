use std::collections::HashMap;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use dashmap::DashMap;
use futures::future::try_join_all;
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use reqwest::StatusCode;
use reqwest::header::{ACCEPT, CONTENT_TYPE, HeaderMap, RETRY_AFTER};
use schema_registry_converter::async_impl::schema_registry::{
    SrSettings, get_all_versions, perform_sr_call,
};
use schema_registry_converter::error::SRCError;
use schema_registry_converter::schema_registry_common::SrCall;
use serde::Deserialize;
use streamling_config::KafkaConfig;
use streamling_core::error::StreamlingError;
use streamling_core::retry::retry_if_retriable_until_cancelled;
use streamling_core::{streamling_err, streamling_user_err};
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

const SCHEMA_REGISTRY_CONTENT_TYPE: &str = "application/vnd.schemaregistry.v1+json";
/// Matches `schema_registry_converter`'s 30s total request timeout on `main`
/// (with no shorter separate connect timeout) so slow connections or registries
/// answering in 15–30s still succeed during normal startup.
const SCHEMA_REGISTRY_HTTP_TIMEOUT: Duration = Duration::from_secs(30);
/// Upper ceiling on how long an in-flight attempt 1 may continue once SIGTERM
/// arrives. Also capped dynamically by `shutdown::remaining_budget()` minus
/// `SHUTDOWN_DRAIN_MARGIN` so a hung registry can never outlive the watchdog
/// even if SIGTERM arrived earlier during the preceding GET lookup.
const SCHEMA_REGISTRY_SHUTDOWN_GRACE: Duration = Duration::from_secs(15);
const SHUTDOWN_DRAIN_MARGIN: Duration = Duration::from_secs(5);
/// Upper bound on attempts for startup Avro schema registration so a wrong
/// `schema_registry_url`, broken TLS, or permanent HTTP 500 fails startup
/// instead of stalling the sink indefinitely while the pipeline looks running.
/// With 100ms doubling backoff (+ up to 50% jitter), 8 attempts span ~13–19s of
/// backoff (plus request time), enough to ride out Confluent `50002` register
/// timeouts and transient 503/429 blips without hanging forever.
const SCHEMA_REGISTRY_POST_MAX_ATTEMPTS: u32 = 8;
/// Wall-clock ceiling for startup schema registration across all attempts and
/// backoff sleeps so slow connect/read timeouts cannot compound unboundedly.
const SCHEMA_REGISTRY_POST_RETRY_BUDGET: Duration = Duration::from_secs(60);
const SCHEMA_REGISTRY_POST_INITIAL_BACKOFF: Duration = Duration::from_millis(100);
const SCHEMA_REGISTRY_POST_MAX_BACKOFF: Duration = Duration::from_secs(30);
/// Cap on bytes buffered from a 2xx `POST /subjects/{subject}/versions`
/// response. Newer Confluent `RegisterSchemaResponse` payloads can echo the
/// full registered schema string alongside `id`, so keep this well above any
/// real schema while still guarding against unbounded allocation.
const MAX_SUCCESS_BODY_BYTES: usize = 4 * 1024 * 1024;
/// Cap on bytes buffered from an error response body for diagnostics.
const MAX_ERROR_BODY_BYTES: usize = 4 * 1024;
/// Separate short deadline for reading optional error-body diagnostics once
/// the HTTP status has already determined the retry/fail-fast outcome, so a
/// stalled error body cannot hold startup for the full 30s request timeout.
const ERROR_BODY_READ_TIMEOUT: Duration = Duration::from_secs(2);
const MAX_ERROR_BODY_CHARS: usize = 512;

/// RFC 3986 unreserved characters (`ALPHA / DIGIT / "-" / "." / "_" / "~"`) stay
/// unencoded; every other byte — including `/`, `;` (Jetty/Jersey matrix-param
/// delimiter), `?`, `#`, `%`, spaces, and non-ASCII UTF-8 — is percent-encoded
/// so a subject name always stays a single path segment.
const SUBJECT_SEGMENT_ENCODE_SET: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

fn schema_registry_http_client() -> &'static reqwest::Client {
    static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
    CLIENT.get_or_init(|| {
        reqwest::Client::builder()
            .timeout(SCHEMA_REGISTRY_HTTP_TIMEOUT)
            .build()
            .expect("failed to build Schema Registry HTTP client")
    })
}

#[derive(Deserialize)]
struct PostSchemaResponse {
    id: Option<u32>,
}

#[derive(Deserialize)]
struct SchemaRegistryErrorBody {
    error_code: Option<i64>,
    message: Option<String>,
}

fn build_subject_versions_url(
    base_url: &str,
    subject: &str,
) -> streamling_core::error::Result<String> {
    // Never interpolate the raw `base_url` in error messages: reqwest accepts
    // Basic Auth credentials in URL userinfo (`https://user:pass@host`), so
    // printing the raw value on a typo would leak credentials into logs.
    let mut parsed = reqwest::Url::parse(base_url)
        .map_err(|e| streamling_user_err!("invalid schema_registry_url: {e}"))?;
    if !matches!(parsed.scheme(), "http" | "https") || parsed.host_str().is_none() {
        return Err(streamling_user_err!(
            "invalid schema_registry_url: expected an http(s) URL with a host"
        ));
    }
    if parsed.cannot_be_a_base() {
        return Err(streamling_user_err!(
            "invalid schema_registry_url: URL cannot be used as a base path"
        ));
    }
    parsed.set_query(None);
    parsed.set_fragment(None);
    let base = parsed.as_str().trim_end_matches('/');
    let encoded_subject = utf8_percent_encode(subject, SUBJECT_SEGMENT_ENCODE_SET);
    Ok(format!("{base}/subjects/{encoded_subject}/versions"))
}

/// Parse an RFC 9110 `Retry-After` header into a relative delay, supporting
/// delta-seconds (`Retry-After: 30`) and all three RFC 9110 §5.6.7 HTTP-date
/// formats (IMF-fixdate, RFC 850, and asctime) via `httpdate::parse_http_date`.
fn parse_retry_after(headers: &HeaderMap, now: std::time::SystemTime) -> Option<Duration> {
    let raw = headers.get(RETRY_AFTER)?.to_str().ok()?.trim();
    if let Ok(secs) = raw.parse::<u64>() {
        return Some(Duration::from_secs(secs));
    }
    let target = httpdate::parse_http_date(raw).ok()?;
    Some(target.duration_since(now).unwrap_or(Duration::ZERO))
}

/// Upper clamp applied before converting a server-supplied `Retry-After` into a
/// monotonic `Instant` so absurd values (e.g. `u64::MAX`) cannot overflow.
const MAX_RETRY_AFTER_CLAMP: Duration = Duration::from_secs(86_400 * 365);

struct PostAttemptError {
    err: StreamlingError,
    /// Monotonic instant anchored when the response headers arrived, so time
    /// spent reading the response body counts toward the server's cooldown.
    retry_not_before: Option<tokio::time::Instant>,
}

impl From<StreamlingError> for PostAttemptError {
    fn from(err: StreamlingError) -> Self {
        Self {
            err,
            retry_not_before: None,
        }
    }
}

/// Read up to `max_bytes` from `resp` via streaming chunks so a huge proxy or
/// registry response cannot allocate unbounded memory. Returns `(text, truncated)`.
async fn read_bounded_body(
    mut resp: reqwest::Response,
    max_bytes: usize,
) -> std::result::Result<(String, bool), reqwest::Error> {
    let mut buf = Vec::new();
    let mut truncated = false;
    while let Some(chunk) = resp.chunk().await? {
        let remaining = max_bytes.saturating_sub(buf.len());
        if chunk.len() > remaining {
            buf.extend_from_slice(&chunk[..remaining]);
            truncated = true;
            break;
        }
        buf.extend_from_slice(&chunk);
    }
    Ok((String::from_utf8_lossy(&buf).into_owned(), truncated))
}

fn truncate_for_display(text: &str, already_truncated: bool) -> String {
    if text.chars().count() > MAX_ERROR_BODY_CHARS {
        let prefix: String = text.chars().take(MAX_ERROR_BODY_CHARS).collect();
        format!("{prefix}... (truncated)")
    } else if already_truncated {
        format!("{text}... (truncated)")
    } else {
        text.to_string()
    }
}

fn format_registry_error_body(body: &str, body_truncated: bool) -> String {
    if let Ok(parsed) = serde_json::from_str::<SchemaRegistryErrorBody>(body) {
        match (parsed.error_code, parsed.message) {
            (Some(code), Some(msg)) => {
                return format!(
                    "error_code={code}, message={}",
                    truncate_for_display(msg.trim(), false)
                );
            }
            (Some(code), None) => return format!("error_code={code}"),
            (None, Some(msg)) => return truncate_for_display(msg.trim(), false),
            (None, None) => {}
        }
    }
    let trimmed = body.trim();
    if trimmed.is_empty() {
        "<empty response body>".to_string()
    } else {
        truncate_for_display(trimmed, body_truncated)
    }
}

/// Register an Avro schema with Confluent-compatible Schema Registry, retrying
/// transient HTTP/transport failures (`500`/`502`/`503`/`504` including Confluent
/// `50002` register timeouts, `408`, `429`, and connection/timeout errors) up to
/// [`SCHEMA_REGISTRY_POST_MAX_ATTEMPTS`] attempts within
/// [`SCHEMA_REGISTRY_POST_RETRY_BUDGET`] (or until shutdown).
///
/// Replaces `schema_registry_converter::post_schema`, which ignores HTTP status
/// codes, swallows `error_code`/`message` into `"Could not get id from response"`,
/// and marks every non-200 JSON error as non-retriable.
pub(crate) async fn post_avro_schema_with_retry(
    config: &KafkaConfig,
    subject: &str,
    schema_json: &str,
) -> streamling_core::error::Result<u32> {
    let shutdown = streamling_core::shutdown::subscribe();
    post_avro_schema_with_retry_cancellable(config, subject, schema_json, shutdown).await
}

/// [`post_avro_schema_with_retry`] with an explicit shutdown watch so unit tests
/// can cancel retries without toggling the process-global signal.
pub(crate) async fn post_avro_schema_with_retry_cancellable(
    config: &KafkaConfig,
    subject: &str,
    schema_json: &str,
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> streamling_core::error::Result<u32> {
    post_avro_schema_with_retry_bounded(
        config,
        subject,
        schema_json,
        shutdown,
        SCHEMA_REGISTRY_POST_MAX_ATTEMPTS,
        SCHEMA_REGISTRY_POST_RETRY_BUDGET,
    )
    .await
}

async fn wait_for_shutdown(rx: &mut tokio::sync::watch::Receiver<bool>) {
    if rx.wait_for(|&v| v).await.is_err() {
        // Sender gone: never falsely trigger cancellation.
        std::future::pending::<()>().await;
    }
}

/// Wait until shutdown is requested AND a process hard-exit deadline is armed,
/// then sleep for the remaining first-attempt grace window (leaving
/// `SHUTDOWN_DRAIN_MARGIN` for sink teardown).
///
/// Clean bounded-source completion flips `shutdown` to `true` without arming
/// the hard-exit watchdog (`hard_exit_deadline() == None`), so attempt 1 keeps
/// its full 30s request window (matching `main`) until a real hard-exit
/// deadline is armed.
async fn wait_for_hard_exit_grace<F>(
    shutdown: &mut tokio::sync::watch::Receiver<bool>,
    hard_exit_deadline: &F,
    max_shutdown_grace: Duration,
) where
    F: Fn() -> Option<std::time::Instant>,
{
    wait_for_shutdown(shutdown).await;
    let hard_exit = loop {
        if let Some(at) = hard_exit_deadline() {
            break at;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let remaining_for_post = hard_exit
        .saturating_duration_since(std::time::Instant::now())
        .saturating_sub(SHUTDOWN_DRAIN_MARGIN);
    let grace = max_shutdown_grace.min(remaining_for_post);
    if !grace.is_zero() {
        tokio::time::sleep(grace).await;
    }
}

/// Non-deterministic per-attempt jitter in `[0, max_jitter)` using OS-seeded
/// `RandomState` so concurrent pods retrying a registry blip spread out instead
/// of retrying in lockstep.
fn random_jitter(max_jitter: Duration) -> Duration {
    use std::hash::{BuildHasher, RandomState};
    let max_ms = u64::try_from(max_jitter.as_millis()).unwrap_or(u64::MAX);
    if max_ms == 0 {
        return Duration::ZERO;
    }
    Duration::from_millis(RandomState::new().hash_one(0u8) % max_ms)
}

/// [`post_avro_schema_with_retry`] with explicit shutdown watch, attempt cap,
/// and wall-clock retry budget.
pub(crate) async fn post_avro_schema_with_retry_bounded(
    config: &KafkaConfig,
    subject: &str,
    schema_json: &str,
    shutdown: tokio::sync::watch::Receiver<bool>,
    max_attempts: u32,
    retry_budget: Duration,
) -> streamling_core::error::Result<u32> {
    post_avro_schema_with_retry_inner(
        config,
        subject,
        schema_json,
        shutdown,
        max_attempts,
        retry_budget,
        SCHEMA_REGISTRY_SHUTDOWN_GRACE,
        streamling_core::shutdown::hard_exit_deadline,
        |_| {},
    )
    .await
}

async fn post_avro_schema_with_retry_inner<D, S>(
    config: &KafkaConfig,
    subject: &str,
    schema_json: &str,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
    max_attempts: u32,
    retry_budget: Duration,
    max_shutdown_grace: Duration,
    hard_exit_deadline: D,
    mut on_backoff_sleep: S,
) -> streamling_core::error::Result<u32>
where
    D: Fn() -> Option<std::time::Instant>,
    S: FnMut(Duration),
{
    let base_url = config
        .schema_registry_url
        .as_deref()
        .ok_or_else(|| streamling_user_err!("schema_registry_url is required for Avro format"))?;
    let url = build_subject_versions_url(base_url, subject)?;
    let payload = serde_json::json!({
        "schema": schema_json,
        "schemaType": "AVRO",
    })
    .to_string();
    let client = schema_registry_http_client();
    let op_name = format!("schema-registry post_schema(subject='{subject}')");
    let max_attempts = max_attempts.max(1);
    let deadline = tokio::time::Instant::now() + retry_budget;

    let mut attempt: u32 = 0;
    let mut backoff = SCHEMA_REGISTRY_POST_INITIAL_BACKOFF;
    let mut last_err: Option<StreamlingError> = None;

    loop {
        attempt = attempt.saturating_add(1);
        let req_fut = post_avro_schema_once(
            client,
            &url,
            config.schema_registry_username.as_deref(),
            config.schema_registry_password.as_deref(),
            subject,
            &payload,
        );

        let result = if attempt == 1 {
            // First-attempt-always drain rule (matching `streamling-retry`):
            // during normal startup or clean bounded-source completion (where
            // no hard-exit watchdog is armed) allow the full 30s HTTP timeout
            // (bounded by `deadline`); once a hard-exit deadline IS armed
            // (SIGTERM / component failure), cap attempt 1 by `max_shutdown_grace`
            // and `hard_exit - SHUTDOWN_DRAIN_MARGIN` so a hung registry cannot
            // outlive the watchdog.
            let mut in_flight_shutdown = shutdown.clone();
            tokio::select! {
                res = req_fut => res,
                _ = wait_for_hard_exit_grace(
                    &mut in_flight_shutdown,
                    &hard_exit_deadline,
                    max_shutdown_grace,
                ) => return Err(streamling_err!(
                    "cancelled Schema Registry registration for subject '{subject}' after shutdown grace period"
                )),
                _ = tokio::time::sleep_until(deadline) => return Err(streamling_err!(
                    "failed to register Avro schema for subject '{subject}' after {attempt} attempt(s) (retry budget exhausted)"
                )),
            }
        } else {
            // On retries, honor shutdown and the startup retry deadline
            // immediately instead of burning up to 15s against a sick registry.
            let mut in_flight_shutdown = shutdown.clone();
            tokio::select! {
                res = req_fut => res,
                _ = wait_for_shutdown(&mut in_flight_shutdown) => {
                    let msg = format!(
                        "cancelled Schema Registry registration for subject '{subject}' due to shutdown (attempt {attempt}/{max_attempts})"
                    );
                    return Err(match last_err.take() {
                        Some(prev) => StreamlingError::with_cause(msg, prev),
                        None => streamling_err!("{msg}"),
                    });
                }
                _ = tokio::time::sleep_until(deadline) => {
                    let msg = format!(
                        "failed to register Avro schema for subject '{subject}' after {attempt} attempt(s) (retry budget exhausted)"
                    );
                    return Err(match last_err.take() {
                        Some(prev) => StreamlingError::with_cause(msg, prev),
                        None => streamling_err!("{msg}"),
                    });
                }
            }
        };

        let (err, retry_not_before) = match result {
            Ok(id) => {
                if attempt > 1 {
                    tracing::warn!("{op_name} recovered after {attempt} attempts");
                }
                return Ok(id);
            }
            Err(PostAttemptError { err, .. }) if !err.is_retriable() => return Err(err),
            Err(PostAttemptError {
                err,
                retry_not_before,
            }) => (err, retry_not_before),
        };

        if *shutdown.borrow_and_update() {
            tracing::warn!(
                "{op_name} cancelled by shutdown after {attempt} attempt(s); surfacing the last error"
            );
            return Err(err);
        }

        let now = tokio::time::Instant::now();
        let remaining = deadline.saturating_duration_since(now);
        if attempt >= max_attempts || remaining.is_zero() {
            tracing::error!(
                error.internal = err.is_internal(),
                error.retriable = err.is_retriable(),
                "{op_name} failed after {attempt} attempt(s); giving up:\n{err:?}"
            );
            return Err(StreamlingError::with_cause(
                format!(
                    "failed to register Avro schema for subject '{subject}' after {attempt} attempt(s)"
                ),
                err,
            ));
        }

        // Convert the header-anchored not-before instant into the remaining
        // server cooldown after subtracting body-read time.
        let retry_after = retry_not_before.map(|nb| nb.saturating_duration_since(now));
        if let Some(nb) = retry_not_before
            && nb >= deadline
        {
            let wait_secs = nb.saturating_duration_since(now).as_secs();
            tracing::error!(
                error.internal = err.is_internal(),
                error.retriable = err.is_retriable(),
                "{op_name} Retry-After ({wait_secs}s remaining) exceeds remaining startup retry budget ({}s) after {attempt} attempt(s); giving up:\n{err:?}",
                remaining.as_secs()
            );
            return Err(StreamlingError::with_cause(
                format!(
                    "failed to register Avro schema for subject '{subject}' after {attempt} attempt(s) \
                     (Retry-After {wait_secs}s exceeds remaining retry budget)"
                ),
                err,
            ));
        }

        if attempt > 5 {
            tracing::error!(
                error.internal = err.is_internal(),
                error.retriable = err.is_retriable(),
                "{op_name} failed (attempt {attempt}/{max_attempts}, retriable):\n{err:?}\nRetrying..."
            );
        } else {
            tracing::warn!(
                error.internal = err.is_internal(),
                error.retriable = err.is_retriable(),
                "{op_name} failed (attempt {attempt}/{max_attempts}, retriable):\n{err:?}\nRetrying..."
            );
        }

        last_err = Some(err);

        let jitter = random_jitter(backoff / 2);
        let default_sleep = (backoff + jitter).min(SCHEMA_REGISTRY_POST_MAX_BACKOFF);
        // Honor server-requested `Retry-After` cooldowns (e.g. HTTP 429) while
        // staying bounded by the remaining startup budget and shutdown signal.
        let sleep_dur = retry_after
            .map_or(default_sleep, |ra| ra.max(default_sleep))
            .min(remaining);

        on_backoff_sleep(sleep_dur);
        tokio::select! {
            _ = tokio::time::sleep(sleep_dur) => {}
            _ = wait_for_shutdown(&mut shutdown) => {
                tracing::warn!(
                    "{op_name} cancelled by shutdown after {attempt} attempt(s); surfacing the last error"
                );
                return Err(last_err.take().expect("last_err set before backoff sleep"));
            }
        }

        // If the backoff sleep woke only because the retry budget expired,
        // stop now with the real underlying error instead of issuing another
        // request past the deadline.
        if tokio::time::Instant::now() >= deadline {
            let prev = last_err.take().expect("last_err set before backoff sleep");
            tracing::error!(
                error.internal = prev.is_internal(),
                error.retriable = prev.is_retriable(),
                "{op_name} retry budget exhausted after {attempt} attempt(s); giving up:\n{prev:?}"
            );
            return Err(StreamlingError::with_cause(
                format!(
                    "failed to register Avro schema for subject '{subject}' after {attempt} attempt(s) (retry budget exhausted)"
                ),
                prev,
            ));
        }

        backoff = backoff
            .saturating_mul(2)
            .min(SCHEMA_REGISTRY_POST_MAX_BACKOFF);
    }
}

async fn post_avro_schema_once(
    client: &reqwest::Client,
    url: &str,
    username: Option<&str>,
    password: Option<&str>,
    subject: &str,
    payload: &str,
) -> std::result::Result<u32, PostAttemptError> {
    let mut req = client
        .post(url)
        .header(CONTENT_TYPE, SCHEMA_REGISTRY_CONTENT_TYPE)
        .header(ACCEPT, SCHEMA_REGISTRY_CONTENT_TYPE)
        .body(payload.to_owned());

    // Match `KafkaConfig::get_schema_registry_settings` (GET path), which
    // attaches Basic auth only when both username and password are present.
    if let (Some(user), Some(pass)) = (username, password) {
        req = req.basic_auth(user, Some(pass));
    }

    let resp = req.send().await.map_err(|e| {
        // Strip the URL from reqwest errors so embedded userinfo credentials
        // in `schema_registry_url` never leak into logs or diagnostics.
        let e = e.without_url();
        if e.is_builder() {
            streamling_user_err!("invalid Schema Registry request for subject '{subject}': {e}")
        } else {
            StreamlingError::retriable_with_cause(
                format!("HTTP request to Schema Registry failed for subject '{subject}'"),
                e,
            )
        }
    })?;

    // Classify status BEFORE reading the body: if a registry or proxy returns
    // a terminal status (e.g. 401/403/409/422) and then truncates or stalls
    // the body, a body-read failure must not reclassify it as retriable.
    let status = resp.status();

    if status.is_success() {
        let (body, truncated) = read_bounded_body(resp, MAX_SUCCESS_BODY_BYTES)
            .await
            .map_err(|e| {
                StreamlingError::retriable_with_cause(
                    format!(
                        "failed reading Schema Registry response body (HTTP {status}) for subject '{subject}'"
                    ),
                    e.without_url(),
                )
            })?;
        if truncated {
            return Err(streamling_err!(
                "Schema Registry returned oversized HTTP {} response body (>{} bytes) for subject '{}': {}",
                status,
                MAX_SUCCESS_BODY_BYTES,
                subject,
                format_registry_error_body(&body, true)
            )
            .into());
        }
        return match serde_json::from_str::<PostSchemaResponse>(&body) {
            Ok(PostSchemaResponse { id: Some(id) }) => Ok(id),
            _ => Err(streamling_err!(
                "Schema Registry returned HTTP {} for subject '{}' without a schema id: {}",
                status,
                subject,
                format_registry_error_body(&body, false)
            )
            .into()),
        };
    }

    let retriable = matches!(
        status,
        StatusCode::REQUEST_TIMEOUT
            | StatusCode::TOO_MANY_REQUESTS
            | StatusCode::INTERNAL_SERVER_ERROR
            | StatusCode::BAD_GATEWAY
            | StatusCode::SERVICE_UNAVAILABLE
            | StatusCode::GATEWAY_TIMEOUT
    );
    let retry_not_before = if matches!(
        status,
        StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE
    ) {
        parse_retry_after(resp.headers(), std::time::SystemTime::now())
            .map(|delay| tokio::time::Instant::now() + delay.min(MAX_RETRY_AFTER_CLAMP))
    } else {
        None
    };
    let detail = match tokio::time::timeout(
        ERROR_BODY_READ_TIMEOUT,
        read_bounded_body(resp, MAX_ERROR_BODY_BYTES),
    )
    .await
    {
        Ok(Ok((body, truncated))) => format_registry_error_body(&body, truncated),
        Ok(Err(e)) => format!("<failed to read response body: {}>", e.without_url()),
        Err(_) => "<timed out reading response body>".to_string(),
    };

    if retriable {
        Err(PostAttemptError {
            err: StreamlingError::retriable(format!(
                "Schema Registry returned HTTP {status} registering subject '{subject}': {detail}"
            )),
            retry_not_before,
        })
    } else if status == StatusCode::CONFLICT {
        Err(streamling_user_err!(
            "failed to register schema with Schema Registry (subject: '{subject}', HTTP {status}: {detail}). \
             A schema already registered for this subject must be compatible with the one this sink writes \
             under the subject's compatibility level"
        )
        .into())
    } else if matches!(
        status,
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN | StatusCode::UNPROCESSABLE_ENTITY
    ) {
        Err(streamling_user_err!(
            "failed to register schema with Schema Registry (subject: '{subject}', HTTP {status}: {detail})"
        )
        .into())
    } else {
        Err(streamling_err!(
            "failed to register schema with Schema Registry (subject: '{subject}', HTTP {status}: {detail})"
        )
        .into())
    }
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

    mod post_avro_schema_tests {
        use super::*;
        use mockito::Matcher;

        fn test_kafka_config(url: Option<String>, auth: Option<(&str, &str)>) -> KafkaConfig {
            KafkaConfig {
                brokers: "localhost:9092".to_string(),
                security_protocol: "PLAINTEXT".to_string(),
                sasl_mechanism: None,
                sasl_username: None,
                sasl_password: None,
                schema_registry_url: url,
                schema_registry_username: auth.map(|(u, _)| u.to_string()),
                schema_registry_password: auth.map(|(_, p)| p.to_string()),
                consumer_group_id: None,
                client_id: None,
                lag_report_interval_ms: None,
            }
        }

        #[tokio::test]
        async fn post_avro_schema_succeeds_with_auth_and_encoded_subject() {
            let mut server = Server::new_async().await;
            let schema =
                r#"{"type":"record","name":"v3","fields":[{"name":"id","type":"string"}]}"#;
            let expected_body = serde_json::json!({
                "schema": schema,
                "schemaType": "AVRO",
            });
            let mock = server
                .mock("POST", "/subjects/team%2Fraw.blocks-value/versions")
                .match_header("content-type", SCHEMA_REGISTRY_CONTENT_TYPE)
                .match_header("accept", SCHEMA_REGISTRY_CONTENT_TYPE)
                .match_header("authorization", "Basic dXNlcjpwYXNz")
                .match_body(Matcher::Json(expected_body))
                .with_status(200)
                .with_header("content-type", SCHEMA_REGISTRY_CONTENT_TYPE)
                .with_body(r#"{"id": 6248}"#)
                .expect(1)
                .create_async()
                .await;

            // Trailing slash on base URL must be normalized cleanly.
            let cfg = test_kafka_config(Some(format!("{}/", server.url())), Some(("user", "pass")));
            let (_tx, rx) = tokio::sync::watch::channel(false);

            let id =
                post_avro_schema_with_retry_cancellable(&cfg, "team/raw.blocks-value", schema, rx)
                    .await
                    .expect("registration should succeed");

            assert_eq!(id, 6248);
            mock.assert_async().await;
        }

        #[tokio::test]
        async fn post_avro_schema_retries_http_500_register_timeout_and_succeeds() {
            let mut server = Server::new_async().await;
            let fail = server
                .mock(
                    "POST",
                    "/subjects/ethereum.prism.raw_blocks.v3-value/versions",
                )
                .with_status(500)
                .with_header("content-type", SCHEMA_REGISTRY_CONTENT_TYPE)
                .with_body(r#"{"error_code":50002,"message":"Register operation timed out"}"#)
                .expect(1)
                .create_async()
                .await;
            let ok = server
                .mock(
                    "POST",
                    "/subjects/ethereum.prism.raw_blocks.v3-value/versions",
                )
                .with_status(200)
                .with_header("content-type", SCHEMA_REGISTRY_CONTENT_TYPE)
                .with_body(r#"{"id":6248}"#)
                .expect(1)
                .create_async()
                .await;

            let cfg = test_kafka_config(Some(server.url()), None);
            let (_tx, rx) = tokio::sync::watch::channel(false);

            let id = post_avro_schema_with_retry_cancellable(
                &cfg,
                "ethereum.prism.raw_blocks.v3-value",
                r#"{"type":"string"}"#,
                rx,
            )
            .await
            .expect("transient 50002 register timeout must retry and succeed");

            assert_eq!(id, 6248);
            fail.assert_async().await;
            ok.assert_async().await;
        }

        #[tokio::test]
        async fn post_avro_schema_retries_http_429_and_succeeds() {
            let mut server = Server::new_async().await;
            let throttled = server
                .mock("POST", "/subjects/rate.limited-value/versions")
                .with_status(429)
                .with_body("too many requests")
                .expect(1)
                .create_async()
                .await;
            let ok = server
                .mock("POST", "/subjects/rate.limited-value/versions")
                .with_status(200)
                .with_body(r#"{"id":99}"#)
                .expect(1)
                .create_async()
                .await;

            let cfg = test_kafka_config(Some(server.url()), None);
            let (_tx, rx) = tokio::sync::watch::channel(false);

            let id = post_avro_schema_with_retry_cancellable(
                &cfg,
                "rate.limited-value",
                r#"{"type":"string"}"#,
                rx,
            )
            .await
            .expect("429 should retry and succeed");

            assert_eq!(id, 99);
            throttled.assert_async().await;
            ok.assert_async().await;
        }

        #[tokio::test]
        async fn post_avro_schema_does_not_retry_http_409_and_surfaces_compat_detail() {
            let mut server = Server::new_async().await;
            let conflict = server
                .mock("POST", "/subjects/incompat-value/versions")
                .with_status(409)
                .with_header("content-type", SCHEMA_REGISTRY_CONTENT_TYPE)
                .with_body(r#"{"error_code":409,"message":"Schema being registered is incompatible with an earlier schema"}"#)
                .expect(1)
                .create_async()
                .await;

            let cfg = test_kafka_config(Some(server.url()), None);
            let (_tx, rx) = tokio::sync::watch::channel(false);

            let err = post_avro_schema_with_retry_cancellable(
                &cfg,
                "incompat-value",
                r#"{"type":"string"}"#,
                rx,
            )
            .await
            .expect_err("409 incompatibility must fail immediately without retry");

            let msg = format!("{err:#}");
            assert!(msg.contains("409"), "expected HTTP 409 in error: {msg}");
            assert!(
                msg.contains("incompatible with an earlier schema"),
                "expected registry message in error: {msg}"
            );
            assert!(
                msg.contains("compatibility level"),
                "expected compatibility guidance for 409: {msg}"
            );
            conflict.assert_async().await;
        }

        #[tokio::test]
        async fn post_avro_schema_does_not_retry_http_422_and_surfaces_real_error() {
            let mut server = Server::new_async().await;
            let invalid = server
                .mock("POST", "/subjects/invalid-value/versions")
                .with_status(422)
                .with_header("content-type", SCHEMA_REGISTRY_CONTENT_TYPE)
                .with_body(
                    r#"{"error_code":42201,"message":"Input schema is an invalid Avro schema"}"#,
                )
                .expect(1)
                .create_async()
                .await;

            let cfg = test_kafka_config(Some(server.url()), None);
            let (_tx, rx) = tokio::sync::watch::channel(false);

            let err = post_avro_schema_with_retry_cancellable(
                &cfg,
                "invalid-value",
                r#"{"type":"bogus"}"#,
                rx,
            )
            .await
            .expect_err("422 invalid schema must fail immediately");

            let msg = format!("{err:#}");
            assert!(msg.contains("422"), "expected HTTP 422 in error: {msg}");
            assert!(msg.contains("42201"), "expected error_code in error: {msg}");
            assert!(
                msg.contains("invalid Avro schema"),
                "expected registry message in error: {msg}"
            );
            assert!(
                !msg.contains("compatibility level"),
                "non-409 error must not print misleading compatibility prose: {msg}"
            );
            invalid.assert_async().await;
        }

        #[tokio::test]
        async fn post_avro_schema_stops_retrying_on_shutdown_with_real_error() {
            let mut server = Server::new_async().await;
            let _always_500 = server
                .mock("POST", "/subjects/outage-value/versions")
                .with_status(500)
                .with_body(r#"{"error_code":50002,"message":"Register operation timed out"}"#)
                .expect_at_least(1)
                .create_async()
                .await;

            let cfg = test_kafka_config(Some(server.url()), None);
            // Already cancelled before call: first attempt still runs and returns
            // the actual HTTP 500 / 50002 error instead of looping forever.
            let (_tx, rx) = tokio::sync::watch::channel(true);

            let err = post_avro_schema_with_retry_cancellable(
                &cfg,
                "outage-value",
                r#"{"type":"string"}"#,
                rx,
            )
            .await
            .expect_err("cancelled retry must surface the transient error");

            let msg = format!("{err:#}");
            assert!(msg.contains("500"), "expected HTTP 500 in error: {msg}");
            assert!(
                msg.contains("50002") && msg.contains("Register operation timed out"),
                "expected real Confluent error detail in error: {msg}"
            );
        }

        #[tokio::test]
        async fn post_avro_schema_rejects_200_missing_id() {
            let mut server = Server::new_async().await;
            let _ok_no_id = server
                .mock("POST", "/subjects/no-id-value/versions")
                .with_status(200)
                .with_body(r#"{"unexpected":true}"#)
                .expect(1)
                .create_async()
                .await;

            let cfg = test_kafka_config(Some(server.url()), None);
            let (_tx, rx) = tokio::sync::watch::channel(false);

            let err = post_avro_schema_with_retry_cancellable(
                &cfg,
                "no-id-value",
                r#"{"type":"string"}"#,
                rx,
            )
            .await
            .expect_err("200 response missing id must fail");

            let msg = format!("{err:#}");
            assert!(
                msg.contains("without a schema id") && msg.contains("unexpected"),
                "expected diagnostic body in error: {msg}"
            );
        }

        #[tokio::test]
        async fn post_avro_schema_rejects_malformed_url_immediately_as_user_error() {
            for bad_url in ["", "localhost:8081", "ftp://registry.local:8081", "http://"] {
                let cfg = test_kafka_config(Some(bad_url.to_string()), None);
                let (_tx, rx) = tokio::sync::watch::channel(false);
                let err = post_avro_schema_with_retry_cancellable(
                    &cfg,
                    "bad.url-value",
                    r#"{"type":"string"}"#,
                    rx,
                )
                .await
                .expect_err("malformed schema_registry_url must fail fast");

                assert!(
                    !err.is_internal(),
                    "malformed schema_registry_url '{bad_url}' should be a user error, got: {err:#}"
                );
                assert!(
                    !err.is_retriable(),
                    "malformed schema_registry_url '{bad_url}' must not be retriable"
                );
            }
        }

        #[tokio::test]
        async fn post_avro_schema_encodes_semicolons_and_spaces_in_subject() {
            let mut server = Server::new_async().await;
            let mock = server
                .mock("POST", "/subjects/sub%3Bmatrix%20name-value/versions")
                .with_status(200)
                .with_body(r#"{"id":77}"#)
                .expect(1)
                .create_async()
                .await;

            // Query string / fragment on base URL must not corrupt the path.
            let cfg = test_kafka_config(Some(format!("{}/?ignored=1#frag", server.url())), None);
            let (_tx, rx) = tokio::sync::watch::channel(false);

            let id = post_avro_schema_with_retry_cancellable(
                &cfg,
                "sub;matrix name-value",
                r#"{"type":"string"}"#,
                rx,
            )
            .await
            .expect("encoded subject must match");

            assert_eq!(id, 77);
            mock.assert_async().await;
        }

        #[tokio::test]
        async fn post_avro_schema_does_not_retry_401_403_501_and_retries_503() {
            let mut server = Server::new_async().await;
            for (status, subject, expect_user_err) in [
                (401, "unauth-value", true),
                (403, "forbidden-value", true),
                (501, "not-impl-value", false),
            ] {
                let mock = server
                    .mock("POST", format!("/subjects/{subject}/versions").as_str())
                    .with_status(status)
                    .with_body("rejected")
                    .expect(1)
                    .create_async()
                    .await;
                let cfg = test_kafka_config(Some(server.url()), None);
                let (_tx, rx) = tokio::sync::watch::channel(false);
                let err = post_avro_schema_with_retry_cancellable(
                    &cfg,
                    subject,
                    r#"{"type":"string"}"#,
                    rx,
                )
                .await
                .expect_err("non-retriable status must fail immediately");
                assert_eq!(
                    !err.is_internal(),
                    expect_user_err,
                    "HTTP {status} user-error classification mismatch: {err:#}"
                );
                mock.assert_async().await;
            }

            let unavailable = server
                .mock("POST", "/subjects/flaky-value/versions")
                .with_status(503)
                .with_body("service unavailable")
                .expect(1)
                .create_async()
                .await;
            let ok = server
                .mock("POST", "/subjects/flaky-value/versions")
                .with_status(200)
                .with_body(r#"{"id":123}"#)
                .expect(1)
                .create_async()
                .await;
            let cfg = test_kafka_config(Some(server.url()), None);
            let (_tx, rx) = tokio::sync::watch::channel(false);
            let id = post_avro_schema_with_retry_cancellable(
                &cfg,
                "flaky-value",
                r#"{"type":"string"}"#,
                rx,
            )
            .await
            .expect("503 must retry and succeed");
            assert_eq!(id, 123);
            unavailable.assert_async().await;
            ok.assert_async().await;
        }

        #[test]
        fn format_registry_error_body_handles_empty_and_truncates_long_bodies() {
            assert_eq!(
                format_registry_error_body("   ", false),
                "<empty response body>"
            );
            let long = "x".repeat(MAX_ERROR_BODY_CHARS + 50);
            let formatted = format_registry_error_body(&long, false);
            assert!(formatted.ends_with("... (truncated)"));
            assert_eq!(
                formatted.len(),
                MAX_ERROR_BODY_CHARS + "... (truncated)".len()
            );

            // Structured JSON `message` values must obey the same display cap.
            let long_structured =
                serde_json::json!({ "error_code": 40901, "message": long }).to_string();
            let formatted_structured = format_registry_error_body(&long_structured, false);
            assert!(formatted_structured.starts_with("error_code=40901, message="));
            assert!(formatted_structured.ends_with("... (truncated)"));
            assert_eq!(
                formatted_structured.len(),
                "error_code=40901, message=".len() + MAX_ERROR_BODY_CHARS + "... (truncated)".len()
            );
        }

        #[tokio::test]
        async fn post_avro_schema_bounds_oversized_error_and_success_bodies() {
            let mut server = Server::new_async().await;
            let huge_error = "E".repeat(MAX_ERROR_BODY_BYTES * 4);
            let err_mock = server
                .mock("POST", "/subjects/huge-err-value/versions")
                .with_status(409)
                .with_body(huge_error)
                .expect(1)
                .create_async()
                .await;

            let cfg = test_kafka_config(Some(server.url()), None);
            let (_tx, rx) = tokio::sync::watch::channel(false);
            let err = post_avro_schema_with_retry_cancellable(
                &cfg,
                "huge-err-value",
                r#"{"type":"string"}"#,
                rx,
            )
            .await
            .expect_err("409 with oversized body must fail immediately");
            let msg = format!("{err:#}");
            assert!(msg.contains("409") && msg.contains("... (truncated)"));
            assert!(
                msg.len() < MAX_ERROR_BODY_BYTES,
                "formatted error must stay bounded, got {} bytes",
                msg.len()
            );
            err_mock.assert_async().await;

            // Wide schema-echoing 2xx response (e.g. 64 KiB, well above 16 KiB
            // and larger than any test Avro schema) must succeed.
            let wide_success = format!(r#"{{"id":4321,"schema":"{}"}}"#, "S".repeat(64 * 1024));
            let wide_ok_mock = server
                .mock("POST", "/subjects/wide-ok-value/versions")
                .with_status(200)
                .with_body(wide_success)
                .expect(1)
                .create_async()
                .await;
            let (_tx, rx) = tokio::sync::watch::channel(false);
            let id = post_avro_schema_with_retry_cancellable(
                &cfg,
                "wide-ok-value",
                r#"{"type":"string"}"#,
                rx,
            )
            .await
            .expect("wide 200 response echoing schema alongside id must succeed");
            assert_eq!(id, 4321);
            wide_ok_mock.assert_async().await;

            // Only truly pathological multi-MiB responses (> MAX_SUCCESS_BODY_BYTES)
            // are rejected to guard allocation.
            let huge_success = format!(
                r#"{{"id":1,"padding":"{}"}}"#,
                "S".repeat(MAX_SUCCESS_BODY_BYTES + 1024)
            );
            let ok_mock = server
                .mock("POST", "/subjects/huge-ok-value/versions")
                .with_status(200)
                .with_body(huge_success)
                .expect(1)
                .create_async()
                .await;
            let (_tx, rx) = tokio::sync::watch::channel(false);
            let err = post_avro_schema_with_retry_cancellable(
                &cfg,
                "huge-ok-value",
                r#"{"type":"string"}"#,
                rx,
            )
            .await
            .expect_err("oversized 200 body must be rejected without unbounded buffering");
            let msg = format!("{err:#}");
            assert!(
                msg.contains("oversized HTTP 200"),
                "expected oversized response diagnostic, got: {msg}"
            );
            ok_mock.assert_async().await;
        }

        #[tokio::test]
        async fn post_avro_schema_does_not_stall_on_open_error_body() {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            use tokio::net::TcpListener;

            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();

            #[allow(clippy::disallowed_methods)]
            let server_task = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut buf = [0u8; 1024];
                let _ = stream.read(&mut buf).await;
                // Send 409 headers with Content-Length > 0 and hold the socket
                // open indefinitely without writing the body.
                let headers = "HTTP/1.1 409 Conflict\r\nContent-Length: 200\r\n\r\n";
                let _ = stream.write_all(headers.as_bytes()).await;
                let _ = stream.flush().await;
                tokio::time::sleep(Duration::from_secs(60)).await;
                drop(stream);
            });

            let cfg = test_kafka_config(Some(format!("http://{addr}")), None);
            let (_tx, rx) = tokio::sync::watch::channel(false);

            // Must fall back to status-only diagnostics at ERROR_BODY_READ_TIMEOUT
            // (2s) rather than waiting for the 30s HTTP request timeout.
            let err = tokio::time::timeout(
                Duration::from_secs(8),
                post_avro_schema_with_retry_cancellable(
                    &cfg,
                    "stalled-error-body-value",
                    r#"{"type":"string"}"#,
                    rx,
                ),
            )
            .await
            .expect(
                "stalled error body must time out at diagnostic deadline, not 30s request timeout",
            )
            .expect_err("409 with stalled body must fail immediately without retry");

            server_task.abort();
            assert!(!err.is_internal());
            assert!(!err.is_retriable());
            let msg = format!("{err:#}");
            assert!(msg.contains("409"), "expected HTTP 409 in error: {msg}");
            assert!(
                msg.contains("timed out reading response body"),
                "expected diagnostic timeout fallback in error: {msg}"
            );
        }

        #[tokio::test]
        async fn post_avro_schema_omits_basic_auth_when_password_missing() {
            let mut server = Server::new_async().await;
            let mock = server
                .mock("POST", "/subjects/no-pass-value/versions")
                .match_header("authorization", Matcher::Missing)
                .with_status(200)
                .with_body(r#"{"id":55}"#)
                .expect(1)
                .create_async()
                .await;

            let mut cfg = test_kafka_config(Some(server.url()), None);
            cfg.schema_registry_username = Some("only-user".to_string());
            let (_tx, rx) = tokio::sync::watch::channel(false);

            let id = post_avro_schema_with_retry_cancellable(
                &cfg,
                "no-pass-value",
                r#"{"type":"string"}"#,
                rx,
            )
            .await
            .expect("registration without password must match GET auth behavior");

            assert_eq!(id, 55);
            mock.assert_async().await;
        }

        #[tokio::test]
        async fn post_avro_schema_does_not_retry_terminal_status_with_truncated_body() {
            use std::sync::atomic::{AtomicUsize, Ordering};
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            use tokio::net::TcpListener;

            for (status_line, code, expect_compat_msg) in [
                ("409 Conflict", "409", true),
                ("422 Unprocessable Entity", "422", false),
                ("401 Unauthorized", "401", false),
            ] {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = listener.local_addr().unwrap();
                let hits = Arc::new(AtomicUsize::new(0));
                let hits_srv = Arc::clone(&hits);

                let status_line = status_line.to_string();
                #[allow(clippy::disallowed_methods)]
                let server_task = tokio::spawn(async move {
                    // Accept up to 2 connections so a broken retry would be
                    // observed rather than masked by a refused port.
                    for _ in 0..2 {
                        let Ok((mut stream, _)) = listener.accept().await else {
                            break;
                        };
                        hits_srv.fetch_add(1, Ordering::SeqCst);
                        let mut buf = [0u8; 1024];
                        let _ = stream.read(&mut buf).await;
                        // Declare Content-Length larger than the bytes we send,
                        // then close immediately so `resp.text()` returns an
                        // incomplete-body error.
                        let raw = format!(
                            "HTTP/1.1 {status_line}\r\nContent-Length: 200\r\nConnection: close\r\n\r\n{{\"error"
                        );
                        let _ = stream.write_all(raw.as_bytes()).await;
                        let _ = stream.shutdown().await;
                    }
                });

                let cfg = test_kafka_config(Some(format!("http://{addr}")), None);
                let (_tx, rx) = tokio::sync::watch::channel(false);

                let err = post_avro_schema_with_retry_cancellable(
                    &cfg,
                    "truncated-value",
                    r#"{"type":"string"}"#,
                    rx,
                )
                .await
                .expect_err("terminal status with truncated body must fail immediately");

                server_task.abort();
                assert_eq!(
                    hits.load(Ordering::SeqCst),
                    1,
                    "terminal HTTP {code} with truncated body must not be retried"
                );
                assert!(
                    !err.is_internal(),
                    "HTTP {code} must stay a user error even when body read fails: {err:#}"
                );
                assert!(!err.is_retriable());
                let msg = format!("{err:#}");
                assert!(msg.contains(code), "expected HTTP {code} in error: {msg}");
                assert!(
                    msg.contains("failed to read response body"),
                    "expected body-read fallback diagnostic in error: {msg}"
                );
                if expect_compat_msg {
                    assert!(
                        msg.contains("compatibility level"),
                        "expected 409 compatibility guidance in error: {msg}"
                    );
                }
            }
        }

        #[tokio::test]
        async fn post_avro_schema_gives_up_after_max_attempts_on_permanent_500() {
            let mut server = Server::new_async().await;
            let always_500 = server
                .mock("POST", "/subjects/perm-500-value/versions")
                .with_status(500)
                .with_body(r#"{"error_code":50002,"message":"Register operation timed out"}"#)
                .expect(3)
                .create_async()
                .await;

            let cfg = test_kafka_config(Some(server.url()), None);
            let (_tx, rx) = tokio::sync::watch::channel(false);

            let err = post_avro_schema_with_retry_bounded(
                &cfg,
                "perm-500-value",
                r#"{"type":"string"}"#,
                rx,
                3,
                Duration::from_secs(30),
            )
            .await
            .expect_err("permanent 500 must fail once max_attempts is exhausted");

            assert!(!err.is_retriable());
            let msg = format!("{err:#}");
            assert!(
                msg.contains("after 3 attempt(s)"),
                "expected attempt count in error: {msg}"
            );
            assert!(
                msg.contains("500") && msg.contains("50002"),
                "expected underlying HTTP 500/50002 cause in error: {msg}"
            );
            always_500.assert_async().await;
        }

        #[tokio::test]
        async fn post_avro_schema_gives_up_on_unreachable_host_after_bounded_attempts() {
            // Bind an ephemeral local port and drop the listener immediately so
            // connections fail fast with connection refused.
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            drop(listener);

            let cfg = test_kafka_config(Some(format!("http://{addr}")), None);
            let (_tx, rx) = tokio::sync::watch::channel(false);

            let err = tokio::time::timeout(
                Duration::from_secs(5),
                post_avro_schema_with_retry_bounded(
                    &cfg,
                    "unreachable-value",
                    r#"{"type":"string"}"#,
                    rx,
                    2,
                    Duration::from_secs(10),
                ),
            )
            .await
            .expect("unreachable host must fail within bounded attempts, not hang")
            .expect_err("unreachable host must error");

            assert!(!err.is_retriable());
            let msg = format!("{err:#}");
            assert!(
                msg.contains("after 2 attempt(s)"),
                "expected bounded attempt count in error: {msg}"
            );
        }

        #[tokio::test]
        async fn post_avro_schema_gives_up_when_retry_budget_exhausted() {
            let mut server = Server::new_async().await;
            let _always_503 = server
                .mock("POST", "/subjects/budget-value/versions")
                .with_status(503)
                .with_body("service unavailable")
                .expect_at_least(1)
                .create_async()
                .await;

            let cfg = test_kafka_config(Some(server.url()), None);
            let (_tx, rx) = tokio::sync::watch::channel(false);

            let start = Instant::now();
            let err = post_avro_schema_with_retry_bounded(
                &cfg,
                "budget-value",
                r#"{"type":"string"}"#,
                rx,
                100,
                Duration::from_millis(250),
            )
            .await
            .expect_err("exhausted retry budget must stop retrying");

            assert!(
                start.elapsed() < Duration::from_secs(2),
                "retry budget must bound total elapsed time, took {:?}",
                start.elapsed()
            );
            assert!(!err.is_retriable());
            let msg = format!("{err:#}");
            assert!(
                msg.contains("503") && msg.contains("service unavailable"),
                "expected real underlying 503 cause in error: {msg}"
            );
        }

        #[tokio::test]
        async fn post_avro_schema_allows_first_attempt_to_finish_on_mid_flight_shutdown() {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            use tokio::net::TcpListener;

            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let (accepted_tx, accepted_rx) = tokio::sync::oneshot::channel();

            #[allow(clippy::disallowed_methods)]
            let server_task = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut buf = [0u8; 1024];
                let _ = stream.read(&mut buf).await;
                let _ = accepted_tx.send(());
                // Simulate a healthy registry taking ~100ms while SIGTERM arrives.
                tokio::time::sleep(Duration::from_millis(100)).await;
                let body = r#"{"id":8080}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: {SCHEMA_REGISTRY_CONTENT_TYPE}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            });

            let cfg = test_kafka_config(Some(format!("http://{addr}")), None);
            let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);

            #[allow(clippy::disallowed_methods)]
            let trigger_shutdown = tokio::spawn(async move {
                let _ = accepted_rx.await;
                let _ = shutdown_tx.send(true);
            });

            let id = post_avro_schema_with_retry_cancellable(
                &cfg,
                "drain-ok-value",
                r#"{"type":"string"}"#,
                shutdown_rx,
            )
            .await
            .expect("first attempt must finish cleanly when shutdown arrives mid-flight");

            assert_eq!(id, 8080);
            server_task.await.unwrap();
            trigger_shutdown.await.unwrap();
        }

        #[tokio::test]
        async fn post_avro_schema_cancels_stalled_first_attempt_after_shutdown_grace() {
            use tokio::io::AsyncReadExt;
            use tokio::net::TcpListener;

            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let (accepted_tx, accepted_rx) = tokio::sync::oneshot::channel();

            #[allow(clippy::disallowed_methods)]
            let server_task = tokio::spawn(async move {
                // Accept attempt 1 and stall indefinitely without responding.
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut buf = [0u8; 1024];
                let _ = stream.read(&mut buf).await;
                let _ = accepted_tx.send(());
                tokio::time::sleep(Duration::from_secs(60)).await;
                drop(stream);
            });

            let cfg = test_kafka_config(Some(format!("http://{addr}")), None);
            let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);

            #[allow(clippy::disallowed_methods)]
            let trigger_shutdown = tokio::spawn(async move {
                let _ = accepted_rx.await;
                let _ = shutdown_tx.send(true);
            });

            let err = tokio::time::timeout(
                Duration::from_secs(5),
                post_avro_schema_with_retry_inner(
                    &cfg,
                    "stalled-first-attempt-value",
                    r#"{"type":"string"}"#,
                    shutdown_rx,
                    3,
                    Duration::from_secs(60),
                    Duration::from_millis(120),
                    || Some(std::time::Instant::now() + Duration::from_secs(25)),
                    |_| {},
                ),
            )
            .await
            .expect("stalled first attempt must abort after shutdown grace, not wait 30s")
            .expect_err("expired shutdown grace must return an error");

            server_task.abort();
            trigger_shutdown.await.unwrap();
            let msg = format!("{err:#}");
            assert!(
                msg.contains("after shutdown grace period"),
                "expected shutdown grace expiry message: {msg}"
            );
        }

        #[tokio::test]
        async fn post_avro_schema_keeps_first_attempt_alive_on_bounded_source_completion() {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            use tokio::net::TcpListener;

            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let (accepted_tx, accepted_rx) = tokio::sync::oneshot::channel();

            #[allow(clippy::disallowed_methods)]
            let server_task = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut buf = [0u8; 1024];
                let _ = stream.read(&mut buf).await;
                let _ = accepted_tx.send(());
                // Respond after 250ms — well past the 50ms `max_shutdown_grace`
                // — simulating a slow but successful POST during clean bounded
                // source completion (where no hard-exit watchdog is armed).
                tokio::time::sleep(Duration::from_millis(250)).await;
                let body = r#"{"id":9191}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: {SCHEMA_REGISTRY_CONTENT_TYPE}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            });

            let cfg = test_kafka_config(Some(format!("http://{addr}")), None);
            let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);

            #[allow(clippy::disallowed_methods)]
            let trigger_shutdown = tokio::spawn(async move {
                let _ = accepted_rx.await;
                let _ = shutdown_tx.send(true);
            });

            let id = post_avro_schema_with_retry_inner(
                &cfg,
                "bounded-source-done-value",
                r#"{"type":"string"}"#,
                shutdown_rx,
                3,
                Duration::from_secs(60),
                Duration::from_millis(50),
                || None, // Watchdog not armed on clean bounded-source completion
                |_| {},
            )
            .await
            .expect("first POST must not be cut short by shutdown grace when no hard-exit deadline is armed");

            assert_eq!(id, 9191);
            server_task.await.unwrap();
            trigger_shutdown.await.unwrap();
        }

        #[tokio::test]
        async fn post_avro_schema_enforces_retry_budget_on_stalled_first_attempt() {
            use tokio::io::AsyncReadExt;
            use tokio::net::TcpListener;

            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();

            #[allow(clippy::disallowed_methods)]
            let server_task = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut buf = [0u8; 1024];
                let _ = stream.read(&mut buf).await;
                tokio::time::sleep(Duration::from_secs(60)).await;
                drop(stream);
            });

            let cfg = test_kafka_config(Some(format!("http://{addr}")), None);
            let (_tx, rx) = tokio::sync::watch::channel(false);

            let err = tokio::time::timeout(
                Duration::from_secs(3),
                post_avro_schema_with_retry_bounded(
                    &cfg,
                    "stalled-budget-value",
                    r#"{"type":"string"}"#,
                    rx,
                    3,
                    Duration::from_millis(200),
                ),
            )
            .await
            .expect("short retry_budget must bound a stalled first attempt instead of waiting 30s")
            .expect_err("stalled first attempt past retry_budget must error");

            server_task.abort();
            assert!(!err.is_retriable());
            assert!(
                format!("{err:#}").contains("retry budget exhausted"),
                "expected retry budget diagnostic: {err:#}"
            );
        }

        #[tokio::test]
        async fn post_avro_schema_cancels_in_flight_retry_on_shutdown() {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            use tokio::net::TcpListener;

            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let (retry_started_tx, retry_started_rx) = tokio::sync::oneshot::channel();

            #[allow(clippy::disallowed_methods)]
            let server_task = tokio::spawn(async move {
                // Attempt 1: immediate 500/50002 to enter retry path.
                let (mut s1, _) = listener.accept().await.unwrap();
                let mut buf = [0u8; 1024];
                let _ = s1.read(&mut buf).await;
                let body = r#"{"error_code":50002,"message":"Register operation timed out"}"#;
                let resp = format!(
                    "HTTP/1.1 500 Internal Server Error\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = s1.write_all(resp.as_bytes()).await;
                drop(s1);

                // Attempt 2: accept connection and stall without responding.
                let (mut s2, _) = listener.accept().await.unwrap();
                let _ = s2.read(&mut buf).await;
                let _ = retry_started_tx.send(());
                tokio::time::sleep(Duration::from_secs(30)).await;
                drop(s2);
            });

            let cfg = test_kafka_config(Some(format!("http://{addr}")), None);
            let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);

            #[allow(clippy::disallowed_methods)]
            let trigger_shutdown = tokio::spawn(async move {
                let _ = retry_started_rx.await;
                let _ = shutdown_tx.send(true);
            });

            let err = tokio::time::timeout(
                Duration::from_secs(5),
                post_avro_schema_with_retry_cancellable(
                    &cfg,
                    "cancel-retry-value",
                    r#"{"type":"string"}"#,
                    shutdown_rx,
                ),
            )
            .await
            .expect("shutdown must cancel an in-flight retry promptly (before 15s HTTP timeout)")
            .expect_err("cancelled retry must return an error");

            server_task.abort();
            trigger_shutdown.await.unwrap();
            let msg = format!("{err:#}");
            assert!(
                msg.contains("due to shutdown"),
                "expected shutdown cancellation message: {msg}"
            );
            assert!(
                msg.contains("50002"),
                "expected prior 50002 cause preserved on retry cancellation: {msg}"
            );
        }

        #[tokio::test]
        async fn post_avro_schema_redacts_credentials_from_rejected_url_errors() {
            // Rejected URLs carrying userinfo credentials must never print the
            // raw URL or credentials in validation errors.
            for bad_url in [
                "ftp://sr_user:super_secret_pw@registry.local:8081",
                "http://sr_user:super_secret_pw@",
                "http://sr_user:super_secret_pw@bad host:8081",
            ] {
                let cfg = test_kafka_config(Some(bad_url.to_string()), None);
                let (_tx, rx) = tokio::sync::watch::channel(false);
                let err = post_avro_schema_with_retry_cancellable(
                    &cfg,
                    "secret-url-value",
                    r#"{"type":"string"}"#,
                    rx,
                )
                .await
                .expect_err("malformed URL with credentials must fail");

                assert!(!err.is_internal());
                assert!(!err.is_retriable());
                let msg = format!("{err:#}");
                assert!(
                    !msg.contains("sr_user") && !msg.contains("super_secret_pw"),
                    "rejected URL error must not leak credentials: {msg}"
                );
            }

            // Transport failures on an unreachable host with embedded userinfo
            // must also strip the URL before surfacing the error.
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            drop(listener);
            let cfg =
                test_kafka_config(Some(format!("http://sr_user:super_secret_pw@{addr}")), None);
            let (_tx, rx) = tokio::sync::watch::channel(false);
            let err = post_avro_schema_with_retry_bounded(
                &cfg,
                "secret-transport-value",
                r#"{"type":"string"}"#,
                rx,
                1,
                Duration::from_secs(5),
            )
            .await
            .expect_err("unreachable host must fail");
            let msg = format!("{err:#}");
            assert!(
                !msg.contains("sr_user") && !msg.contains("super_secret_pw"),
                "transport error must not leak embedded URL credentials: {msg}"
            );
        }

        #[tokio::test]
        async fn post_avro_schema_honors_retry_after_on_http_429() {
            let mut server = Server::new_async().await;
            let throttled = server
                .mock("POST", "/subjects/retry-after-429-value/versions")
                .with_status(429)
                .with_header("retry-after", "1")
                .with_body("rate limited")
                .expect(1)
                .create_async()
                .await;
            let ok = server
                .mock("POST", "/subjects/retry-after-429-value/versions")
                .with_status(200)
                .with_body(r#"{"id":321}"#)
                .expect(1)
                .create_async()
                .await;

            let cfg = test_kafka_config(Some(server.url()), None);
            let (_tx, rx) = tokio::sync::watch::channel(false);

            let start = Instant::now();
            let id = post_avro_schema_with_retry_cancellable(
                &cfg,
                "retry-after-429-value",
                r#"{"type":"string"}"#,
                rx,
            )
            .await
            .expect("429 with Retry-After should retry after cooldown and succeed");

            let elapsed = start.elapsed();
            assert_eq!(id, 321);
            assert!(
                elapsed >= Duration::from_millis(900),
                "expected Retry-After cooldown (~1s, longer than ~107ms default backoff), got {elapsed:?}"
            );
            throttled.assert_async().await;
            ok.assert_async().await;
        }

        #[tokio::test]
        async fn post_avro_schema_cancels_retry_after_sleep_on_shutdown() {
            use std::sync::atomic::{AtomicUsize, Ordering};
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            use tokio::net::TcpListener;

            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let hits = Arc::new(AtomicUsize::new(0));
            let hits_srv = Arc::clone(&hits);

            #[allow(clippy::disallowed_methods)]
            let server_task = tokio::spawn(async move {
                let (mut s1, _) = listener.accept().await.unwrap();
                hits_srv.fetch_add(1, Ordering::SeqCst);
                let mut buf = [0u8; 1024];
                let _ = s1.read(&mut buf).await;
                let resp = "HTTP/1.1 429 Too Many Requests\r\nRetry-After: 30\r\nContent-Length: 12\r\nConnection: close\r\n\r\nrate limited";
                let _ = s1.write_all(resp.as_bytes()).await;
                let _ = s1.shutdown().await;

                // Keep listening so an unexpected second POST would increment `hits`.
                if let Ok((_s2, _)) = listener.accept().await {
                    hits_srv.fetch_add(1, Ordering::SeqCst);
                }
            });

            let cfg = test_kafka_config(Some(format!("http://{addr}")), None);
            let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
            let (entered_sleep_tx, mut entered_sleep_rx) = tokio::sync::mpsc::unbounded_channel();

            let fut = post_avro_schema_with_retry_inner(
                &cfg,
                "retry-after-cancel-value",
                r#"{"type":"string"}"#,
                shutdown_rx,
                SCHEMA_REGISTRY_POST_MAX_ATTEMPTS,
                SCHEMA_REGISTRY_POST_RETRY_BUDGET,
                SCHEMA_REGISTRY_SHUTDOWN_GRACE,
                || None,
                move |dur| {
                    let _ = entered_sleep_tx.send(dur);
                },
            );
            tokio::pin!(fut);

            // Synchronize directly on entry into the 30s Retry-After backoff
            // sleep (no elapsed wall-time guesswork).
            let sleep_dur = tokio::select! {
                res = &mut fut => panic!("registration exited before entering Retry-After sleep: {res:?}"),
                dur = entered_sleep_rx.recv() => dur.expect("backoff callback must fire"),
            };
            assert!(
                sleep_dur >= Duration::from_secs(25),
                "expected ~30s Retry-After sleep, got {sleep_dur:?}"
            );

            // Signal shutdown once inside the cooldown sleep; it must cancel
            // immediately without issuing a second POST.
            let _ = shutdown_tx.send(true);
            let err = tokio::time::timeout(Duration::from_secs(3), fut)
                .await
                .expect("shutdown must cancel a long Retry-After sleep promptly")
                .expect_err("cancelled retry must return an error");

            server_task.abort();
            assert_eq!(
                hits.load(Ordering::SeqCst),
                1,
                "cancelling during Retry-After sleep must not issue a second POST"
            );
            assert!(format!("{err:#}").contains("429"));
        }

        #[tokio::test]
        async fn post_avro_schema_gives_up_promptly_when_retry_after_exceeds_budget() {
            let mut server = Server::new_async().await;
            let throttled = server
                .mock("POST", "/subjects/retry-after-budget-value/versions")
                .with_status(429)
                .with_header("retry-after", "30")
                .with_body("rate limited")
                .expect(1)
                .create_async()
                .await;

            let cfg = test_kafka_config(Some(server.url()), None);
            let (_tx, rx) = tokio::sync::watch::channel(false);

            let start = Instant::now();
            let err = post_avro_schema_with_retry_bounded(
                &cfg,
                "retry-after-budget-value",
                r#"{"type":"string"}"#,
                rx,
                5,
                Duration::from_millis(500),
            )
            .await
            .expect_err("Retry-After exceeding remaining budget must fail promptly");

            assert!(
                start.elapsed() < Duration::from_secs(2),
                "should not wait out budget when Retry-After already exceeds it, took {:?}",
                start.elapsed()
            );
            assert!(!err.is_retriable());
            let msg = format!("{err:#}");
            assert!(msg.contains("429") && msg.contains("Retry-After"));
            throttled.assert_async().await;
        }

        #[test]
        fn parse_retry_after_supports_delta_seconds_and_http_date() {
            let now = std::time::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
            let mut headers = HeaderMap::new();
            headers.insert(RETRY_AFTER, "30".parse().unwrap());
            assert_eq!(
                parse_retry_after(&headers, now),
                Some(Duration::from_secs(30))
            );

            // IMF-fixdate: 1_700_000_000 = Tue, 14 Nov 2023 22:13:20 GMT; +45s = 22:14:05 GMT.
            headers.insert(
                RETRY_AFTER,
                "Tue, 14 Nov 2023 22:14:05 GMT".parse().unwrap(),
            );
            assert_eq!(
                parse_retry_after(&headers, now),
                Some(Duration::from_secs(45))
            );

            // Obsolete RFC 9110 §5.6.7 HTTP-date forms: asctime and RFC 850.
            headers.insert(RETRY_AFTER, "Tue Nov 14 22:14:05 2023".parse().unwrap());
            assert_eq!(
                parse_retry_after(&headers, now),
                Some(Duration::from_secs(45))
            );
            headers.insert(
                RETRY_AFTER,
                "Tuesday, 14-Nov-23 22:14:05 GMT".parse().unwrap(),
            );
            assert_eq!(
                parse_retry_after(&headers, now),
                Some(Duration::from_secs(45))
            );

            // Past HTTP-date clamps to zero.
            headers.insert(
                RETRY_AFTER,
                "Tue, 14 Nov 2023 22:13:00 GMT".parse().unwrap(),
            );
            assert_eq!(parse_retry_after(&headers, now), Some(Duration::ZERO));

            // Invalid calendar date (Feb 31) and garbage are rejected.
            headers.insert(
                RETRY_AFTER,
                "Wed, 31 Feb 2024 22:14:05 GMT".parse().unwrap(),
            );
            assert_eq!(parse_retry_after(&headers, now), None);

            headers.insert(RETRY_AFTER, "not-a-date".parse().unwrap());
            assert_eq!(parse_retry_after(&headers, now), None);
        }

        #[tokio::test]
        async fn post_avro_schema_counts_body_read_time_toward_retry_after_cooldown() {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            use tokio::net::TcpListener;

            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();

            #[allow(clippy::disallowed_methods)]
            let server_task = tokio::spawn(async move {
                // Attempt 1: send 429 + Retry-After: 1 headers immediately, then
                // delay the body by 700ms.
                let (mut s1, _) = listener.accept().await.unwrap();
                let mut buf = [0u8; 1024];
                let _ = s1.read(&mut buf).await;
                let headers = "HTTP/1.1 429 Too Many Requests\r\nRetry-After: 1\r\nContent-Length: 4\r\nConnection: close\r\n\r\n";
                let _ = s1.write_all(headers.as_bytes()).await;
                let _ = s1.flush().await;
                tokio::time::sleep(Duration::from_millis(700)).await;
                let _ = s1.write_all(b"slow").await;
                let _ = s1.shutdown().await;

                // Attempt 2: succeed immediately.
                let (mut s2, _) = listener.accept().await.unwrap();
                let _ = s2.read(&mut buf).await;
                let body = r#"{"id":654}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: {SCHEMA_REGISTRY_CONTENT_TYPE}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = s2.write_all(resp.as_bytes()).await;
                let _ = s2.shutdown().await;
            });

            let cfg = test_kafka_config(Some(format!("http://{addr}")), None);
            let (_tx, rx) = tokio::sync::watch::channel(false);

            // Budget is 1500ms: if Retry-After (1000ms) were restarted after the
            // 700ms body read, 1000ms > 800ms remaining would abort instead of
            // retrying at ~1000ms. Anchoring at header arrival leaves ~300ms of
            // sleep (< 800ms remaining, with generous scheduling margin), so
            // attempt 2 runs and succeeds.
            let start = Instant::now();
            let id = post_avro_schema_with_retry_bounded(
                &cfg,
                "delayed-body-429-value",
                r#"{"type":"string"}"#,
                rx,
                3,
                Duration::from_millis(1500),
            )
            .await
            .expect("header-anchored Retry-After must fit within budget after slow body read");

            let elapsed = start.elapsed();
            server_task.await.unwrap();
            assert_eq!(id, 654);
            assert!(
                elapsed >= Duration::from_millis(900),
                "expected Retry-After cooldown (~1s), got {elapsed:?}"
            );
        }
    }
}
