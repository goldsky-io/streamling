use crate::common::create_logger;
use serde_derive::{Deserialize, Serialize};
use serial_test::serial;
use std::sync::Arc;
use std::time::Duration;
use streamling_state::sqlite::SqliteStateOperatorBackendFactory;
use streamling_state::{
    StateBackendError, StateKey, StateOperatorBackend, StateOperatorBackendFactory,
};

pub mod common;

#[derive(Serialize, Deserialize, Debug, Clone, Eq, PartialEq)]
struct TestValue {
    field1: String,
    field2: i32,
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn test_state_backend_sqlite() -> Result<(), StateBackendError> {
    let _ = create_logger().try_init();

    let dir = tempfile::tempdir().unwrap();
    let db_file = dir.path().join("state.db").display().to_string();

    let factory = SqliteStateOperatorBackendFactory::new(db_file, None, None).await?;
    let backend: Arc<dyn StateOperatorBackend<TestValue>> = factory.create("test_ns");

    let key = StateKey::from("test_key");
    let value = TestValue {
        field1: "test_value".to_string(),
        field2: 42,
    };

    backend.put(key.clone(), value.clone()).await?;
    assert_eq!(backend.get(key.clone()).await?, Some(value.clone()));

    backend.remove(key.clone()).await?;
    assert_eq!(backend.get(key).await?, None);

    Ok(())
}

/// A plugin has a copy of SQLite of its own, whose locks on the file this copy
/// does not see. The lock file stands for the plugin here.
#[tokio::test(flavor = "multi_thread")]
async fn a_save_waits_until_the_other_copy_of_sqlite_is_done() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.db").display().to_string();
    let factory = SqliteStateOperatorBackendFactory::new(path.clone(), None, None)
        .await
        .unwrap();
    let backend: Arc<dyn StateOperatorBackend<i64>> = factory.create("app");
    let key = StateKey::from("source");

    let other = std::fs::File::create(format!("{path}-lock")).unwrap();
    other.lock().unwrap();
    let mut save = std::pin::pin!(backend.put(key.clone(), 7));
    let early = tokio::time::timeout(Duration::from_millis(300), &mut save).await;
    assert!(early.is_err(), "saved while the other copy uses the file");
    other.unlock().unwrap();
    save.await.unwrap();
    assert_eq!(backend.get(key).await.unwrap(), Some(7));
}
