use std::path::{Path, PathBuf};

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(|p| p.parent())
        .expect("crates/streamling-e2e must sit two levels below the repo root")
        .to_path_buf()
}

pub fn find_streamling_binary() -> PathBuf {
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
