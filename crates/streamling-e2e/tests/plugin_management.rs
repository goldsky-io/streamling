//! End-to-end test for npm-based plugin distribution and loading.
//!
//! Builds the in-repo `plugin_examples/basic` shared library, packs it into an
//! npm platform package + meta-package served from a local HTTP mock registry,
//! installs it via `streamling plugin add` / `install --locked` / `list`, runs
//! a real pipeline (`partitioned_source -> partitioned_file_sink`) using
//! `STREAMLING__PLUGIN__MANIFEST`, and verifies tampering detection, allowlist
//! blocking, and `plugin.auto_install`.

use axum::extract::Path as AxumPath;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::get;
use axum::Router;
use base64::Engine as _;
use flate2::{write::GzEncoder, Compression};
use sha2::{Digest, Sha512};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::Output;
use std::sync::Arc;
use streamling_e2e::{build_basic_example_plugin, init_tracing};
use tokio::process::Command;

const ID_STRIDE: i64 = 1_000_000;

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(|p| p.parent())
        .expect("crates/streamling-e2e must sit two levels below the repo root")
        .to_path_buf()
}

fn find_streamling_binary() -> PathBuf {
    if let Ok(path) = std::env::var("E2E_STREAMLING_BIN") {
        return PathBuf::from(path);
    }
    let target = repo_root().join("target");
    for rel in [
        "debug/streamling",
        "release/streamling",
        "release-optimized/streamling",
    ] {
        let candidate = target.join(rel);
        if candidate.exists() {
            return candidate;
        }
    }
    panic!(
        "No prebuilt streamling binary found in {} (run `cargo build -p streamling` or set E2E_STREAMLING_BIN)",
        target.display()
    );
}

fn host_npm_platform() -> (
    &'static str,
    &'static str,
    &'static str,
    Option<&'static str>,
) {
    match (std::env::consts::OS, std::env::consts::ARCH) {
        ("linux", "x86_64") => ("linux-x64", "linux", "x64", Some("glibc")),
        ("linux", "aarch64") => ("linux-arm64", "linux", "arm64", Some("glibc")),
        ("macos", "x86_64") => ("darwin-x64", "darwin", "x64", None),
        ("macos", "aarch64") => ("darwin-arm64", "darwin", "arm64", None),
        ("windows", "x86_64") => ("win32-x64", "win32", "x64", None),
        (os, arch) => panic!("Unsupported test host platform: {os}-{arch}"),
    }
}

fn build_plugin_tgz(lib_path: &Path) -> Vec<u8> {
    let lib_bytes = std::fs::read(lib_path).expect("read compiled basic example plugin");
    let lib_name = lib_path
        .file_name()
        .and_then(|n| n.to_str())
        .expect("library filename");

    let mut gz = GzEncoder::new(Vec::new(), Compression::default());
    {
        let mut builder = tar::Builder::new(&mut gz);
        let mut header = tar::Header::new_gnu();
        header.set_size(lib_bytes.len() as u64);
        header.set_mode(0o755);
        header.set_cksum();
        builder
            .append_data(
                &mut header,
                format!("package/lib/{lib_name}"),
                &lib_bytes[..],
            )
            .unwrap();
        builder.finish().unwrap();
    }
    gz.finish().unwrap()
}

fn sri_sha512(bytes: &[u8]) -> String {
    format!(
        "sha512-{}",
        base64::engine::general_purpose::STANDARD.encode(Sha512::digest(bytes))
    )
}

async fn serve_basic_plugin_registry(plugin_lib: &Path) -> String {
    let tgz = Arc::new(build_plugin_tgz(plugin_lib));
    let (plat_suffix, npm_os, npm_cpu, npm_libc) = host_npm_platform();
    let plat_pkg_name = format!("@streamling/plugin-basic-{plat_suffix}");

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");

    let tgz_dl = tgz.clone();
    let base_meta = base_url.clone();

    let app = Router::new()
        .route(
            "/tarballs/plugin-basic.tgz",
            get(move || {
                let b = tgz_dl.clone();
                async move { (*b).clone() }
            }),
        )
        .route(
            "/{pkg}",
            get(move |AxumPath(pkg): AxumPath<String>| {
                let base = base_meta.clone();
                let plat_pkg = plat_pkg_name.clone();
                let integrity = sri_sha512(&tgz);
                async move {
                    if pkg == "@streamling/plugin-basic" {
                        let json = serde_json::json!({
                            "name": "@streamling/plugin-basic",
                            "dist-tags": { "latest": "0.1.0" },
                            "versions": {
                                "0.1.0": {
                                    "version": "0.1.0",
                                    "gitHead": "cafebabe",
                                    "optionalDependencies": {
                                        plat_pkg: "0.1.0"
                                    }
                                }
                            }
                        });
                        return axum::Json(json).into_response();
                    }
                    if pkg == plat_pkg {
                        let mut ver = serde_json::json!({
                            "version": "0.1.0",
                            "os": [npm_os],
                            "cpu": [npm_cpu],
                            "dist": {
                                "tarball": format!("{base}/tarballs/plugin-basic.tgz"),
                                "integrity": integrity
                            }
                        });
                        if let Some(libc) = npm_libc {
                            ver["libc"] = serde_json::json!([libc]);
                        }
                        let json = serde_json::json!({
                            "name": plat_pkg,
                            "versions": { "0.1.0": ver }
                        });
                        return axum::Json(json).into_response();
                    }
                    (StatusCode::NOT_FOUND, format!("unknown package {pkg}")).into_response()
                }
            }),
        );

    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    base_url
}

async fn run_streamling(
    bin: &Path,
    work_dir: &Path,
    cache_dir: &Path,
    state_db: &Path,
    args: &[&str],
    extra_env: &[(&str, &str)],
) -> Output {
    let mut cmd = Command::new(bin);
    cmd.current_dir(work_dir)
        .args(args)
        .env("HOME", work_dir)
        .env("XDG_CACHE_HOME", cache_dir)
        .env("STREAMLING__PLUGIN__CACHE_DIR", cache_dir)
        .env("STREAMLING__STATE_BACKEND__BACKEND_TYPE", "Sqlite")
        .env("STREAMLING__STATE_BACKEND__SQLITE__DATABASE_PATH", state_db);
    for (k, v) in extra_env {
        cmd.env(k, v);
    }
    cmd.output().await.expect("failed to execute streamling")
}

fn written_ids(output_dir: &Path, instances: usize) -> BTreeSet<i64> {
    let mut seen = BTreeSet::new();
    for partition in 0..instances {
        let file = output_dir.join(format!("out-{partition}.csv"));
        let written = std::fs::read_to_string(&file)
            .unwrap_or_else(|e| panic!("instance {partition} must write {file:?}: {e}"));
        for line in written.lines() {
            let id: i64 = line.parse().unwrap();
            assert!(seen.insert(id), "id {id} written twice");
        }
    }
    seen
}

fn expected_ids(partitions: i64, rows: i64) -> BTreeSet<i64> {
    (0..partitions)
        .flat_map(|p| (0..rows).map(move |n| p * ID_STRIDE + n))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_npm_plugin_end_to_end_pipeline_tamper_allowlist_and_auto_install() {
    init_tracing();
    let streamling_bin = find_streamling_binary();
    let basic_lib = build_basic_example_plugin().await;
    let registry_url = serve_basic_plugin_registry(&basic_lib).await;

    let work = tempfile::tempdir().unwrap();
    let cache = tempfile::tempdir().unwrap();
    let state_db = work.path().join("state.db");
    let manifest = work.path().join("streamling-plugins.yaml");

    // 1. Install with a scoped build-time registry, then remove the build secret.
    let npmrc = work.path().join(".npmrc");
    std::fs::write(&npmrc, format!("@streamling:registry={registry_url}\n")).unwrap();
    let add_out = run_streamling(
        &streamling_bin,
        work.path(),
        cache.path(),
        &state_db,
        &[
            "plugin",
            "add",
            "@streamling/plugin-basic@^0.1.0",
            "--manifest",
            manifest.to_str().unwrap(),
        ],
        &[],
    )
    .await;
    assert!(
        add_out.status.success(),
        "plugin add failed: {}",
        String::from_utf8_lossy(&add_out.stderr)
    );

    std::fs::remove_file(npmrc).unwrap();

    // 2. Inspect with `streamling plugin list`.
    let list_out = run_streamling(
        &streamling_bin,
        work.path(),
        cache.path(),
        &state_db,
        &["plugin", "list", "--manifest", manifest.to_str().unwrap()],
        &[],
    )
    .await;
    assert!(
        list_out.status.success(),
        "plugin list failed: {}",
        String::from_utf8_lossy(&list_out.stderr)
    );
    let list_stdout = String::from_utf8_lossy(&list_out.stdout);
    assert!(
        list_stdout.contains("@streamling/plugin-basic@0.1.0"),
        "expected package@version in list output: {list_stdout}"
    );
    assert!(
        list_stdout.contains("basic_plugin.partitioned_source"),
        "expected plugin id in list output: {list_stdout}"
    );
    assert!(
        list_stdout.contains("sdk:"),
        "expected SDK version in list output: {list_stdout}"
    );

    // 3. Run a real pipeline loading the plugin via STREAMLING__PLUGIN__MANIFEST.
    let out_dir_1 = work.path().join("out_1");
    std::fs::create_dir_all(&out_dir_1).unwrap();
    let pipeline_1 = work.path().join("pipeline1.yaml");
    std::fs::write(
        &pipeline_1,
        format!(
            r#"
sources:
  numbers:
    type: basic_plugin.partitioned_source
    rows: "20"
    parallelism: 2
    primary_key: id

transforms: {{}}

sinks:
  out:
    type: basic_plugin.partitioned_file_sink
    from: numbers
    parallelism: 2
    output_dir: "{}"
"#,
            out_dir_1.display()
        ),
    )
    .unwrap();

    let run_out = run_streamling(
        &streamling_bin,
        work.path(),
        cache.path(),
        &state_db,
        &[pipeline_1.to_str().unwrap()],
        &[
            ("STREAMLING__CHECKPOINT_INTERVAL_SEC", "1"),
            ("STREAMLING__PLUGIN__MANIFEST", manifest.to_str().unwrap()),
        ],
    )
    .await;
    assert!(
        run_out.status.success(),
        "pipeline run failed: stderr={}",
        String::from_utf8_lossy(&run_out.stderr)
    );
    assert_eq!(written_ids(&out_dir_1, 2), expected_ids(2, 20));

    // A pipeline using only plugin.path ignores the manifest sitting beside it,
    // even with a deny-all manifest policy and auto-install enabled.
    let legacy = run_streamling(
        &streamling_bin,
        work.path(),
        cache.path(),
        &state_db,
        &[pipeline_1.to_str().unwrap(), "--validate"],
        &[
            ("STREAMLING__PLUGIN__PATH", basic_lib.to_str().unwrap()),
            ("STREAMLING__PLUGIN__ALLOWED_SOURCES", ""),
            ("STREAMLING__PLUGIN__AUTO_INSTALL", "true"),
        ],
    )
    .await;
    assert!(
        legacy.status.success(),
        "{}",
        String::from_utf8_lossy(&legacy.stdout)
    );

    // 4. Allowed-sources deny-all blocks startup even when cache is populated.
    let denied_out = run_streamling(
        &streamling_bin,
        work.path(),
        cache.path(),
        &state_db,
        &[pipeline_1.to_str().unwrap(), "--dry-run"],
        &[
            ("STREAMLING__PLUGIN__MANIFEST", manifest.to_str().unwrap()),
            ("STREAMLING__PLUGIN__ALLOWED_SOURCES", ""),
        ],
    )
    .await;
    assert!(
        !denied_out.status.success(),
        "empty allowlist must block startup"
    );

    // 5. Tampering with the cached library fails before dlopen.
    let cached_lib = list_stdout
        .lines()
        .find_map(|line| line.strip_prefix("@streamling/plugin-basic@0.1.0 ("))
        .and_then(|path| path.strip_suffix(')'))
        .map(PathBuf::from)
        .expect("plugin list must report the cached library path");
    assert!(cached_lib.starts_with(cache.path()));
    assert!(cached_lib.exists(), "expected cached lib at {cached_lib:?}");
    std::fs::write(&cached_lib, b"corrupted-library-bytes").unwrap();

    let tamper_out = run_streamling(
        &streamling_bin,
        work.path(),
        cache.path(),
        &state_db,
        &[pipeline_1.to_str().unwrap(), "--dry-run"],
        &[("STREAMLING__PLUGIN__MANIFEST", manifest.to_str().unwrap())],
    )
    .await;
    assert!(
        !tamper_out.status.success(),
        "tampered cached lib must fail startup"
    );
    let tamper_err = String::from_utf8_lossy(&tamper_out.stderr);
    assert!(
        tamper_err.contains("Integrity verification failed"),
        "expected integrity failure on tampered lib, got: {tamper_err}"
    );

    // 6. Delete cache and run with `auto_install=true` -> downloads, verifies, and succeeds.
    let fresh_cache = tempfile::tempdir().unwrap();
    let out_dir_2 = work.path().join("out_2");
    std::fs::create_dir_all(&out_dir_2).unwrap();
    let pipeline_2 = work.path().join("pipeline2.yaml");
    std::fs::write(
        &pipeline_2,
        format!(
            r#"
sources:
  numbers:
    type: basic_plugin.partitioned_source
    rows: "15"
    parallelism: 2
    primary_key: id

transforms: {{}}

sinks:
  out:
    type: basic_plugin.partitioned_file_sink
    from: numbers
    parallelism: 2
    output_dir: "{}"
"#,
            out_dir_2.display()
        ),
    )
    .unwrap();

    let auto_out = run_streamling(
        &streamling_bin,
        work.path(),
        fresh_cache.path(),
        &state_db,
        &[pipeline_2.to_str().unwrap()],
        &[
            ("STREAMLING__CHECKPOINT_INTERVAL_SEC", "1"),
            ("STREAMLING__PLUGIN__MANIFEST", manifest.to_str().unwrap()),
            ("STREAMLING__PLUGIN__AUTO_INSTALL", "true"),
            ("STREAMLING__PLUGIN__REGISTRY", &registry_url),
        ],
    )
    .await;
    assert!(
        auto_out.status.success(),
        "auto_install pipeline failed: stderr={}",
        String::from_utf8_lossy(&auto_out.stderr)
    );
    assert_eq!(written_ids(&out_dir_2, 2), expected_ids(2, 15));
}
