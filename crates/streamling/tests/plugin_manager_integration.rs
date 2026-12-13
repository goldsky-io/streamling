use axum::Router;
use axum::extract::Path as AxumPath;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::get;
use base64::Engine as _;
use flate2::{Compression, write::GzEncoder};
use sha2::{Digest, Sha256, Sha512};
use std::path::Path;
use std::process::{Command, Output};
use std::sync::Arc;
use streamling::plugin_manager::lockfile::PluginLockfile;
use streamling::plugin_manager::manifest::PluginManifest;
use streamling::plugin_manager::platform::host_platform;

fn make_tgz(lib_name: &str, bytes: &[u8]) -> Vec<u8> {
    let mut gz = GzEncoder::new(Vec::new(), Compression::default());
    {
        let mut builder = tar::Builder::new(&mut gz);
        let mut header = tar::Header::new_gnu();
        header.set_size(bytes.len() as u64);
        header.set_mode(0o755);
        header.set_cksum();
        builder
            .append_data(&mut header, format!("package/lib/{lib_name}"), bytes)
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

fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

async fn start_mock_registry(v1_bytes: &'static [u8], v2_bytes: &'static [u8]) -> String {
    let make_platform_tarballs = |bytes: &'static [u8]| {
        let so = Arc::new(make_tgz("libmock_plugin.so", bytes));
        let dylib = Arc::new(make_tgz("libmock_plugin.dylib", bytes));
        let dll = Arc::new(make_tgz("mock_plugin.dll", bytes));
        (so, dylib, dll)
    };

    let (so_v1, dylib_v1, dll_v1) = make_platform_tarballs(v1_bytes);
    let (so_v2, dylib_v2, dll_v2) = make_platform_tarballs(v2_bytes);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");

    let tgz_for_route = {
        let so_v1 = so_v1.clone();
        let dylib_v1 = dylib_v1.clone();
        let dll_v1 = dll_v1.clone();
        let so_v2 = so_v2.clone();
        let dylib_v2 = dylib_v2.clone();
        let dll_v2 = dll_v2.clone();
        move |ver: &str, ext: &str| -> Option<Arc<Vec<u8>>> {
            match (ver, ext) {
                ("v1", "so") => Some(so_v1.clone()),
                ("v1", "dylib") => Some(dylib_v1.clone()),
                ("v1", "dll") => Some(dll_v1.clone()),
                ("v2", "so") => Some(so_v2.clone()),
                ("v2", "dylib") => Some(dylib_v2.clone()),
                ("v2", "dll") => Some(dll_v2.clone()),
                _ => None,
            }
        }
    };

    let base_meta = base_url.clone();

    let app = Router::new()
        .route(
            "/tarballs/{ver}/{ext}",
            get(move |AxumPath((ver, ext)): AxumPath<(String, String)>| {
                let b = tgz_for_route(&ver, &ext);
                async move {
                    match b {
                        Some(bytes) => (*bytes).clone().into_response(),
                        None => StatusCode::NOT_FOUND.into_response(),
                    }
                }
            }),
        )
        .route(
            "/{pkg}",
            get(move |AxumPath(pkg): AxumPath<String>| {
                let base = base_meta.clone();
                let so_v1_sri = sri_sha512(&so_v1);
                let dylib_v1_sri = sri_sha512(&dylib_v1);
                let dll_v1_sri = sri_sha512(&dll_v1);
                let so_v2_sri = sri_sha512(&so_v2);
                let dylib_v2_sri = sri_sha512(&dylib_v2);
                let dll_v2_sri = sri_sha512(&dll_v2);
                async move {
                    let json = match pkg.as_str() {
                        "@streamling/plugin-mock" => serde_json::json!({
                            "name": "@streamling/plugin-mock",
                            "dist-tags": { "latest": "0.2.0" },
                            "versions": {
                                "0.1.0": {
                                    "version": "0.1.0",
                                    "gitHead": "11111111",
                                    "optionalDependencies": {
                                        "@streamling/plugin-mock-linux-x64": "0.1.0",
                                        "@streamling/plugin-mock-linux-arm64": "0.1.0",
                                        "@streamling/plugin-mock-darwin-x64": "0.1.0",
                                        "@streamling/plugin-mock-darwin-arm64": "0.1.0",
                                        "@streamling/plugin-mock-win32-x64": "0.1.0"
                                    }
                                },
                                "0.2.0": {
                                    "version": "0.2.0",
                                    "gitHead": "22222222",
                                    "optionalDependencies": {
                                        "@streamling/plugin-mock-linux-x64": "0.2.0",
                                        "@streamling/plugin-mock-linux-arm64": "0.2.0",
                                        "@streamling/plugin-mock-darwin-x64": "0.2.0",
                                        "@streamling/plugin-mock-darwin-arm64": "0.2.0",
                                        "@streamling/plugin-mock-win32-x64": "0.2.0"
                                    }
                                }
                            }
                        }),
                        p if p.starts_with("@streamling/plugin-mock-") => {
                            let suffix = p.trim_start_matches("@streamling/plugin-mock-");
                            let (os, cpu, libc, ext, s1, s2) = match suffix {
                                "linux-x64" => {
                                    ("linux", "x64", Some("glibc"), "so", &so_v1_sri, &so_v2_sri)
                                }
                                "linux-arm64" => (
                                    "linux",
                                    "arm64",
                                    Some("glibc"),
                                    "so",
                                    &so_v1_sri,
                                    &so_v2_sri,
                                ),
                                "darwin-x64" => {
                                    ("darwin", "x64", None, "dylib", &dylib_v1_sri, &dylib_v2_sri)
                                }
                                "darwin-arm64" => (
                                    "darwin",
                                    "arm64",
                                    None,
                                    "dylib",
                                    &dylib_v1_sri,
                                    &dylib_v2_sri,
                                ),
                                "win32-x64" => {
                                    ("win32", "x64", None, "dll", &dll_v1_sri, &dll_v2_sri)
                                }
                                _ => {
                                    return (StatusCode::NOT_FOUND, "unknown platform")
                                        .into_response();
                                }
                            };
                            let mut v1 = serde_json::json!({
                                "version": "0.1.0",
                                "os": [os],
                                "cpu": [cpu],
                                "dist": {
                                    "tarball": format!("{base}/tarballs/v1/{ext}"),
                                    "integrity": s1
                                }
                            });
                            let mut v2 = serde_json::json!({
                                "version": "0.2.0",
                                "os": [os],
                                "cpu": [cpu],
                                "dist": {
                                    "tarball": format!("{base}/tarballs/v2/{ext}"),
                                    "integrity": s2
                                }
                            });
                            if let Some(l) = libc {
                                v1["libc"] = serde_json::json!([l]);
                                v2["libc"] = serde_json::json!([l]);
                            }
                            serde_json::json!({
                                "name": p,
                                "versions": { "0.1.0": v1, "0.2.0": v2 }
                            })
                        }
                        _ => return (StatusCode::NOT_FOUND, "not found").into_response(),
                    };
                    axum::Json(json).into_response()
                }
            }),
        );

    // Test mock server task; not part of any pipeline drain.
    #[allow(clippy::disallowed_methods)]
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    base_url
}

async fn run_cli(
    work_dir: &Path,
    cache_dir: &Path,
    args: &[&str],
    extra_env: &[(&str, &str)],
) -> Output {
    let bin = env!("CARGO_BIN_EXE_streamling");
    let work_dir = work_dir.to_path_buf();
    let cache_dir = cache_dir.to_path_buf();
    let args: Vec<String> = args.iter().map(|s| (*s).to_string()).collect();
    let extra_env: Vec<(String, String)> = extra_env
        .iter()
        .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
        .collect();
    tokio::task::spawn_blocking(move || {
        let mut cmd = Command::new(bin);
        cmd.current_dir(&work_dir)
            .args(&args)
            .env("HOME", &work_dir)
            .env("XDG_CACHE_HOME", &cache_dir)
            .env("STREAMLING__PLUGIN__CACHE_DIR", &cache_dir);
        for (k, v) in extra_env {
            cmd.env(k, v);
        }
        cmd.output().expect("failed to execute streamling binary")
    })
    .await
    .expect("spawn_blocking join")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn locked_install_needs_the_build_registry_only_for_downloads() {
    let registry = start_mock_registry(b"build-v1", b"build-v2").await;
    let work = tempfile::tempdir().unwrap();
    let cache = tempfile::tempdir().unwrap();
    let npmrc = work.path().join(".npmrc");
    std::fs::write(&npmrc, format!("@streamling:registry={registry}\n")).unwrap();
    let add = run_cli(
        work.path(),
        cache.path(),
        &["plugin", "add", "@streamling/plugin-mock"],
        &[],
    )
    .await;
    assert!(
        add.status.success(),
        "{}",
        String::from_utf8_lossy(&add.stderr)
    );
    std::fs::remove_file(npmrc).unwrap();

    let args = ["plugin", "install", "--locked"];
    let cached = run_cli(work.path(), cache.path(), &args, &[]).await;
    assert!(
        cached.status.success(),
        "{}",
        String::from_utf8_lossy(&cached.stderr)
    );

    // Explicit overrides remain binding even on cache hits.
    let wrong_registry = run_cli(
        work.path(),
        cache.path(),
        &args,
        &[(
            "STREAMLING__PLUGIN__REGISTRY",
            "https://different.example.org",
        )],
    )
    .await;
    assert!(!wrong_registry.status.success());
    assert!(String::from_utf8_lossy(&wrong_registry.stderr).contains("Lockfile registry mismatch"));

    // A lockfile alone cannot choose the destination for a credentialed download.
    let empty_cache = tempfile::tempdir().unwrap();
    let missing = run_cli(work.path(), empty_cache.path(), &args, &[]).await;
    assert!(!missing.status.success());
    assert!(String::from_utf8_lossy(&missing.stderr).contains("Lockfile registry mismatch"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_add_install_locked_target_allowlist_tamper_and_remove() {
    let registry_url = start_mock_registry(b"v1-binary-bytes", b"v2-binary-bytes").await;
    let work = tempfile::tempdir().unwrap();
    let cache = tempfile::tempdir().unwrap();
    let manifest_path = work.path().join("streamling-plugins.yaml");
    let lock_path = work.path().join("streamling-plugins.lock");
    let host = host_platform().unwrap();

    // 1. Add with semver range preserves ^0.1.0 in manifest and locks 0.1.0.
    let out = run_cli(
        work.path(),
        cache.path(),
        &[
            "plugin",
            "add",
            "@streamling/plugin-mock@^0.1.0",
            "--registry",
            &registry_url,
            "--manifest",
            manifest_path.to_str().unwrap(),
        ],
        &[],
    )
    .await;
    assert!(
        out.status.success(),
        "plugin add failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    let manifest = PluginManifest::load(&manifest_path).unwrap();
    assert_eq!(manifest.plugins[0].package, "@streamling/plugin-mock");
    assert_eq!(manifest.plugins[0].version, "^0.1.0");

    let lock = PluginLockfile::load(&lock_path).unwrap();
    assert_eq!(lock.plugins[0].version, "0.1.0");
    assert_eq!(
        lock.plugins[0].platforms[&host]
            .files
            .values()
            .next()
            .unwrap(),
        &sha256_hex(b"v1-binary-bytes")
    );

    // A partial lock is immutable in locked mode. An unlocked install repairs
    // the host asset without discarding the other verified platforms.
    let mut partial = lock.clone();
    partial.plugins[0].platforms.remove(&host);
    partial.save(&lock_path).unwrap();
    let out = run_cli(
        work.path(),
        cache.path(),
        &["plugin", "install", "--locked"],
        &[],
    )
    .await;
    assert!(!out.status.success());
    assert_eq!(PluginLockfile::load(&lock_path).unwrap(), partial);
    let out = run_cli(work.path(), cache.path(), &["plugin", "install"], &[]).await;
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(PluginLockfile::load(&lock_path).unwrap(), lock);

    // 2. Add without version resolves `latest` (0.2.0) and writes exact version.
    let out = run_cli(
        work.path(),
        cache.path(),
        &[
            "plugin",
            "add",
            "@streamling/plugin-mock",
            "--registry",
            &registry_url,
            "--manifest",
            manifest_path.to_str().unwrap(),
        ],
        &[],
    )
    .await;
    assert!(
        out.status.success(),
        "plugin add latest failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let manifest = PluginManifest::load(&manifest_path).unwrap();
    assert_eq!(manifest.plugins[0].version, "0.2.0");
    let lock = PluginLockfile::load(&lock_path).unwrap();
    assert_eq!(lock.plugins[0].version, "0.2.0");

    // 3. Tamper with cached library -> `plugin install --locked` must fail.
    let store_lib =
        streamling::plugin_manager::store::package_store_dir(cache.path(), &lock.plugins[0], host)
            .unwrap()
            .join(
                lock.plugins[0].platforms[&host]
                    .files
                    .keys()
                    .next()
                    .unwrap(),
            );
    std::fs::write(&store_lib, b"tampered-bytes").unwrap();
    let tampered = run_cli(
        work.path(),
        cache.path(),
        &[
            "plugin",
            "install",
            "--locked",
            "--manifest",
            manifest_path.to_str().unwrap(),
        ],
        &[],
    )
    .await;
    assert!(!tampered.status.success(), "tampered store must fail");
    let stderr = String::from_utf8_lossy(&tampered.stderr);
    assert!(
        stderr.contains("Integrity verification failed"),
        "expected integrity failure message, got: {stderr}"
    );

    // 4. Wipe cache, then install --locked --target writes flat target dir.
    let fresh_cache = tempfile::tempdir().unwrap();
    let target_dir = work.path().join("target_plugins");
    let out = run_cli(
        work.path(),
        fresh_cache.path(),
        &[
            "plugin",
            "install",
            "--locked",
            "--target",
            target_dir.to_str().unwrap(),
            "--manifest",
            manifest_path.to_str().unwrap(),
        ],
        &[],
    )
    .await;
    assert!(
        out.status.success(),
        "install --locked --target failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let lib_filename = lock.plugins[0].platforms[&host]
        .files
        .keys()
        .next()
        .unwrap();
    let expected_target_file = target_dir.join(format!("streamling__plugin-mock__{lib_filename}"));
    assert!(expected_target_file.exists());
    assert_eq!(
        std::fs::read(&expected_target_file).unwrap(),
        b"v2-binary-bytes"
    );

    // 5. Allowlist enforcement: empty deny-all and non-matching glob both reject.
    for denied in ["", "@other/*"] {
        let res = run_cli(
            work.path(),
            fresh_cache.path(),
            &[
                "plugin",
                "install",
                "--locked",
                "--manifest",
                manifest_path.to_str().unwrap(),
            ],
            &[("STREAMLING__PLUGIN__ALLOWED_SOURCES", denied)],
        )
        .await;
        assert!(
            !res.status.success(),
            "allowed_sources={denied:?} must reject @streamling/plugin-mock"
        );
    }

    let allowed = run_cli(
        work.path(),
        fresh_cache.path(),
        &[
            "plugin",
            "install",
            "--locked",
            "--manifest",
            manifest_path.to_str().unwrap(),
        ],
        &[("STREAMLING__PLUGIN__ALLOWED_SOURCES", "@streamling/*")],
    )
    .await;
    assert!(
        allowed.status.success(),
        "matching allowlist must succeed: {}",
        String::from_utf8_lossy(&allowed.stderr)
    );

    // 6. Explicit manifest integrity pin mismatch fails cleanly.
    let mut bad_manifest = PluginManifest::load(&manifest_path).unwrap();
    bad_manifest.plugins[0].integrity.insert(
        host,
        "sha512-AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=="
            .to_string(),
    );
    bad_manifest.save(&manifest_path).unwrap();
    let pin_err = run_cli(
        work.path(),
        fresh_cache.path(),
        &[
            "plugin",
            "install",
            "--locked",
            "--manifest",
            manifest_path.to_str().unwrap(),
        ],
        &[],
    )
    .await;
    assert!(!pin_err.status.success(), "mismatched pin must fail");
    assert!(
        String::from_utf8_lossy(&pin_err.stderr).contains("integrity pin mismatch"),
        "got: {}",
        String::from_utf8_lossy(&pin_err.stderr)
    );

    // Re-adding the same package must respect the existing registry and pins.
    let out = run_cli(
        work.path(),
        fresh_cache.path(),
        &["plugin", "add", "@streamling/plugin-mock"],
        &[("STREAMLING__PLUGIN__REGISTRY", &registry_url)],
    )
    .await;
    assert!(
        !out.status.success(),
        "plugin add silently discarded an integrity pin"
    );
    assert_eq!(PluginManifest::load(&manifest_path).unwrap(), bad_manifest);

    // 7. Remove plugin clears both manifest and lockfile.
    let removed = run_cli(
        work.path(),
        fresh_cache.path(),
        &[
            "plugin",
            "remove",
            "@streamling/plugin-mock",
            "--manifest",
            manifest_path.to_str().unwrap(),
        ],
        &[],
    )
    .await;
    assert!(
        removed.status.success(),
        "plugin remove failed: {}",
        String::from_utf8_lossy(&removed.stderr)
    );
    assert!(
        PluginManifest::load(&manifest_path)
            .unwrap()
            .plugins
            .is_empty()
    );
    assert!(PluginLockfile::load(&lock_path).unwrap().plugins.is_empty());
}
