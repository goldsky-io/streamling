/// Simple State Backend backed by in-memory HashMap. Suite for testing and local development.
use crate::{
    StateBackendError, StateBackendErrorKind, StateKey, StateOperatorBackend,
    StateOperatorBackendFactory,
};
use async_trait::async_trait;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::fmt::Debug;
use std::sync::Arc;
use tracing::info;

/// The state by namespace and key.
type States = Arc<RwLock<HashMap<(String, String), Value>>>;

/// Its backends share one state, as those of a database do.
pub struct InMemoryStateOperatorBackendFactory {
    states: States,
}

impl InMemoryStateOperatorBackendFactory {
    pub fn new() -> Result<Self, StateBackendError> {
        Ok(InMemoryStateOperatorBackendFactory {
            states: States::default(),
        })
    }
}

impl Default for InMemoryStateOperatorBackendFactory {
    fn default() -> Self {
        Self::new().expect("Failed to create InMemoryStateOperatorBackendFactory")
    }
}

impl StateOperatorBackendFactory for InMemoryStateOperatorBackendFactory {
    fn create<V>(&self, namespace: &str) -> Arc<dyn StateOperatorBackend<V>>
    where
        V: Serialize + for<'de> Deserialize<'de> + Send + Sync + Clone + Debug + 'static,
    {
        info!(
            "Creating a new in-memory state backend for namespace: {}",
            namespace
        );
        Arc::new(InMemoryStateOperatorBackend {
            namespace: namespace.to_string(),
            states: Arc::clone(&self.states),
        })
    }
}

#[derive(Debug)]
struct InMemoryStateOperatorBackend {
    namespace: String,
    states: States,
}

impl InMemoryStateOperatorBackend {
    fn entry(&self, key: StateKey) -> (String, String) {
        (self.namespace.clone(), key.0)
    }
}

fn json_error(error: serde_json::Error) -> StateBackendError {
    StateBackendError::with_source(
        StateBackendErrorKind::Serialization,
        "failed to convert state",
        error,
    )
}

#[async_trait]
impl<V> StateOperatorBackend<V> for InMemoryStateOperatorBackend
where
    V: Serialize + for<'de> Deserialize<'de> + Send + Sync + Clone + Debug + 'static,
{
    async fn get(&self, key: StateKey) -> Result<Option<V>, StateBackendError> {
        let value = self.states.read().get(&self.entry(key)).cloned();
        value
            .map(serde_json::from_value)
            .transpose()
            .map_err(json_error)
    }

    async fn put(&self, key: StateKey, value: V) -> Result<(), StateBackendError> {
        let value = serde_json::to_value(value).map_err(json_error)?;
        self.states.write().insert(self.entry(key), value);
        Ok(())
    }

    async fn remove(&self, key: StateKey) -> Result<(), StateBackendError> {
        self.states.write().remove(&self.entry(key));
        Ok(())
    }

    async fn clear(&self) -> Result<(), StateBackendError> {
        self.states
            .write()
            .retain(|(namespace, _), _| *namespace != self.namespace);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_derive::{Deserialize, Serialize};

    #[derive(Deserialize, Serialize, Debug, Clone, Eq, PartialEq)]
    struct TestStateString(String);

    #[tokio::test(flavor = "multi_thread")]
    async fn test_in_memory_state_operator_backend_with_strings() -> Result<(), StateBackendError> {
        let factory = InMemoryStateOperatorBackendFactory::new()?;

        let backend: Arc<dyn StateOperatorBackend<TestStateString>> =
            factory.create("test_namespace");

        backend
            .put(
                StateKey::from("key1"),
                TestStateString("value1".to_string()),
            )
            .await?;
        assert_eq!(
            backend.get(StateKey::from("key1")).await?,
            Some(TestStateString("value1".to_string()))
        );

        backend.remove(StateKey::from("key1")).await?;
        assert_eq!(backend.get(StateKey::from("key1")).await?, None);

        backend.clear().await?;

        Ok(())
    }

    #[derive(Serialize, Deserialize, Debug, Clone, Eq, PartialEq)]
    struct TestStateStruct {
        field1: String,
        field2: i32,
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_in_memory_state_operator_backend_with_structs() -> Result<(), StateBackendError> {
        let factory = InMemoryStateOperatorBackendFactory::new()?;

        let backend: Arc<dyn StateOperatorBackend<TestStateStruct>> =
            factory.create("test_namespace");

        let state_struct = TestStateStruct {
            field1: "value1".to_string(),
            field2: 42,
        };

        backend
            .put(StateKey::from("key1"), state_struct.clone())
            .await?;
        assert_eq!(
            backend.get(StateKey::from("key1")).await?,
            Some(state_struct.clone())
        );

        backend.remove(StateKey::from("key1")).await?;
        assert_eq!(backend.get(StateKey::from("key1")).await?, None);

        backend.clear().await?;

        Ok(())
    }
}
