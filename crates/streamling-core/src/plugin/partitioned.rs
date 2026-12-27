//! Partition-capable plugins: described while the topology is built, then
//! instantiated once per physical stream during physical planning, when the
//! stream count is known.

use super::{
    COLUMN_NAME_OP, ExecutionFuture, InstanceExit, PLUGIN_INSTANCE_REGISTRY, PluginChannels,
    PluginId, PluginOptions, collect_labels, create_channels_for_plugin,
    create_plugin_async_runtime, create_plugin_state_backend_config, register_plugin_instance,
    require_plugin, stateful_transform, terminate_plugins, track_exit,
};
use crate::app_config::AppConfig;
use crate::error::{Result, StreamlingError};
use crate::operators::repartition::Placement;
use crate::telemetry::provider::metric_key;
use crate::telemetry::recorder::merge_metadata_tags;
use crate::{streamling_err, streamling_user_bail};
use abi_stable::traits::{IntoReprC, IntoReprRust};
use arrow_schema::{Schema, SchemaRef};
use futures::FutureExt;
use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::Duration;
pub use streamling_plugin::InputPlacement;
use streamling_plugin::{
    PluginInputPlacement, PluginInputPlacement_NE, PluginInstanceContext, PluginPartitionCount,
    SourcePositionsByKey, partition_instance_name,
};
use tokio::runtime::Handle;
use tracing::warn;

/// Why a sink can be planned wider or narrower than it asked for.
const SHARED_INPUT_WIDTH: &str = "sinks that read the same node share one exchange, which runs \
     at the widest `parallelism` among them, or on a single stream if any of them is \
     single-stream or they declare different primary keys (see the startup warning)";

/// Bounds the wait for already-created instances to exit when a later
/// partition of the same node fails to construct. They were never sent
/// `Init`, so they exit as soon as they see `Terminate`.
const ROLLBACK_DRAIN_BOUND: Duration = Duration::from_secs(5);

/// The kind of node a plugin runs as.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PluginKind {
    Source,
    Transform,
    Sink,
}

impl fmt::Display for PluginKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            PluginKind::Source => "source",
            PluginKind::Transform => "transform",
            PluginKind::Sink => "sink",
        })
    }
}

/// The validated partition-count constraints a plugin declared.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PartitionRange {
    minimum: usize,
    maximum: Option<usize>,
    preferred: Option<usize>,
}

impl TryFrom<PluginPartitionCount> for PartitionRange {
    type Error = StreamlingError;

    fn try_from(count: PluginPartitionCount) -> Result<Self> {
        PartitionRange::new(
            count.minimum as usize,
            count.maximum.into_option().map(|m| m as usize),
            count.preferred.into_option().map(|p| p as usize),
        )
    }
}

impl PartitionRange {
    pub fn new(minimum: usize, maximum: Option<usize>, preferred: Option<usize>) -> Result<Self> {
        let range = PartitionRange {
            minimum,
            maximum,
            preferred,
        };
        if range.minimum == 0 {
            return Err(streamling_err!("the minimum partition count is zero"));
        }
        if range.maximum.is_some_and(|maximum| maximum < range.minimum) {
            return Err(streamling_err!(
                "the maximum partition count is below the minimum ({range})"
            ));
        }
        if let Some(preferred) = range.preferred
            && !range.supports(preferred)
        {
            return Err(streamling_err!(
                "the preferred partition count {preferred} is outside the supported range ({range})"
            ));
        }
        Ok(range)
    }
}

impl fmt::Display for PartitionRange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.maximum {
            Some(maximum) if maximum == self.minimum => write!(f, "exactly {maximum}"),
            Some(maximum) => write!(f, "between {} and {maximum}", self.minimum),
            None => write!(f, "at least {}", self.minimum),
        }
    }
}

impl PartitionRange {
    pub fn supports(&self, partitions: usize) -> bool {
        partitions >= self.minimum && self.maximum.is_none_or(|maximum| partitions <= maximum)
    }

    /// Fails unless node `node` can run with `partitions` partitions.
    /// `reason` completes "but {reason}" in the error.
    pub fn check(&self, partitions: usize, node: &str, reason: &str) -> Result<()> {
        if !self.supports(partitions) {
            streamling_user_bail!("plugin '{node}' supports {self} partitions, but {reason}");
        }
        Ok(())
    }

    /// A source's width: its explicit `parallelism`, else the plugin's
    /// preferred count, else 1.
    pub fn source_width(&self, parallelism: Option<usize>, node: &str) -> Result<usize> {
        let (width, reason) = match (parallelism, self.preferred) {
            (Some(parallelism), _) => (parallelism, format!("its parallelism is {parallelism}")),
            (None, Some(preferred)) => (
                preferred,
                format!("its preferred partition count is {preferred}"),
            ),
            (None, None) => (1, "without `parallelism` it runs 1".to_string()),
        };
        self.check(width, node, &reason)?;
        Ok(width)
    }
}

/// One running instance of a plugin node.
#[derive(Clone, Debug)]
pub struct PluginInstance {
    /// Unique per instance: keys the instance registry (which delivers
    /// `Terminate`) and the shutdown diagnostics. `{reference_name}[{i}]`
    /// for a partition instance, the reference name for a single-stream one.
    pub key: String,
    pub channels: Arc<PluginChannels>,
    pub exit: InstanceExit,
    /// Beside tables on a durable backend: a source that reports its position with
    /// every marker, or a transform without state.
    pub restorable: bool,
}

/// The instances behind one plugin node.
#[derive(Clone, Debug)]
pub enum PluginInstances {
    /// A single-stream plugin, created while the topology was built. Its
    /// input is always narrowed to one stream.
    Single(PluginInstance),
    /// A partition-capable plugin, instantiated once its width is known.
    Partitioned(Arc<PartitionedPlugin>),
}

impl PluginInstances {
    /// The instances serving `partitions` streams: the single-stream plugin's
    /// one instance, or one instance per partition.
    pub async fn resolve(
        &self,
        partitions: usize,
        input_schema: Option<SchemaRef>,
    ) -> Result<Vec<PluginInstance>> {
        match self {
            PluginInstances::Single(instance) => Ok(vec![instance.clone()]),
            PluginInstances::Partitioned(plugin) => {
                plugin.instantiate(partitions, input_schema).await
            }
        }
    }
}

/// A partition-capable plugin node: what it declared at planning time, and
/// the instances created for it once its physical width was known.
pub struct PartitionedPlugin {
    kind: PluginKind,
    plugin_type: PluginId,
    reference_name: String,
    options: HashMap<String, String>,
    output_schema: Option<SchemaRef>,
    /// Sorted, so instances can be compared with the description.
    labels: Vec<(String, String)>,
    input_placement: Option<InputPlacement>,
    partitions: PartitionRange,
    /// The node's configured `parallelism`, if any.
    parallelism: Option<usize>,
    app_config: AppConfig,
    /// See [`create_plugin_state_backend_config`].
    committed: Option<SourcePositionsByKey>,
    /// Created at most once: shared scans and multiple consumers plan a node
    /// more than once, but it runs one instance per partition.
    instances: tokio::sync::Mutex<Option<Vec<PluginInstance>>>,
    /// Taken by the run loop so it can await every instance's dispatcher.
    execution_futures: Mutex<Vec<(String, ExecutionFuture)>>,
}

impl fmt::Debug for PartitionedPlugin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PartitionedPlugin")
            .field("kind", &self.kind)
            .field("plugin_type", &self.plugin_type)
            .field("reference_name", &self.reference_name)
            .field("partitions", &self.partitions)
            .finish()
    }
}

fn input_placement(placement: PluginInputPlacement_NE) -> Result<InputPlacement> {
    match placement.as_enum() {
        Ok(PluginInputPlacement::ByPrimaryKey) => Ok(InputPlacement::ByPrimaryKey),
        Ok(PluginInputPlacement::ByColumns { columns }) => Ok(InputPlacement::ByColumns(
            columns.iter().map(|c| c.to_string()).collect(),
        )),
        Ok(PluginInputPlacement::RoundRobin) => Ok(InputPlacement::RoundRobin),
        Ok(PluginInputPlacement::Forward) => Ok(InputPlacement::Forward),
        Err(_) => Err(streamling_err!(
            "it declares an input placement this version of streamling does not support"
        )),
    }
}

impl PartitionedPlugin {
    /// Describes a plugin without creating it. `None` means the plugin only
    /// runs single-stream, through `create`: its library predates
    /// partitioning, or it was registered as a single-stream plugin. Such a
    /// plugin cannot honor a `parallelism` above 1, which fails here instead
    /// of silently running one stream.
    ///
    /// Merges the declared labels into the node's metric metadata, as
    /// creating a single-stream plugin does.
    pub fn describe(
        app_config: &AppConfig,
        reference_name: &str,
        plugin_type: &str,
        kind: PluginKind,
        input_schema: Option<SchemaRef>,
        options: HashMap<String, String>,
        parallelism: Option<usize>,
        committed: Option<SourcePositionsByKey>,
    ) -> Result<Option<Arc<Self>>> {
        let plugin_type: PluginId = plugin_type.to_string().into();
        let single_stream = || {
            if let Some(parallelism) = parallelism.filter(|p| *p > 1) {
                streamling_user_bail!(
                    "plugin '{plugin_type}' only runs single-stream, so it cannot run with \
                     parallelism {parallelism} (its library predates partitioned plugins, or it \
                     is registered as a single-stream plugin)"
                );
            }
            Ok(None)
        };
        let module = require_plugin(&plugin_type)?;
        let (Some(describe), Some(_)) =
            (module.describe_partitioned(), module.create_partitioned())
        else {
            return single_stream();
        };

        let description = describe(
            plugin_type.to_string().into_c(),
            input_schema.map(Into::into).into_c(),
            PluginOptions::new(options.clone()),
        )
        .into_rust()
        .map_err(|e| streamling_err!("Plugin description failed: {:?}", e))?;
        let Some(description) = description.into_option() else {
            return single_stream();
        };

        let invalid = |problem: StreamlingError| {
            streamling_err!(
                "{kind} plugin '{plugin_type}' returned an invalid description: {problem}"
            )
        };
        let output_schema: Option<SchemaRef> =
            description.output_schema.into_option().map(Into::into);
        match (kind, &output_schema) {
            (PluginKind::Source | PluginKind::Transform, None) => {
                return Err(invalid(streamling_err!("it has no output schema")));
            }
            (PluginKind::Sink, Some(_)) => {
                return Err(invalid(streamling_err!("a sink has no output schema")));
            }
            _ => {}
        }
        if let Some(schema) = &output_schema
            && schema.field_with_name(COLUMN_NAME_OP).is_err()
        {
            streamling_user_bail!("Output schema must contain the column '{}'", COLUMN_NAME_OP);
        }
        let input_placement = description
            .input_placement
            .into_option()
            .map(input_placement)
            .transpose()
            .map_err(invalid)?;
        match (kind, &input_placement) {
            (PluginKind::Source, Some(_)) => {
                return Err(invalid(streamling_err!("a source has no input to place")));
            }
            (PluginKind::Transform | PluginKind::Sink, None) => {
                return Err(invalid(streamling_err!("it has no input placement")));
            }
            (_, Some(InputPlacement::ByColumns(columns))) if columns.is_empty() => {
                return Err(invalid(streamling_err!(
                    "it places its input by an empty column list"
                )));
            }
            (PluginKind::Sink, Some(InputPlacement::Forward)) => {
                return Err(invalid(streamling_err!(
                    "a sink cannot read its input `Forward`: sinks that read one node share one \
                     exchange"
                )));
            }
            (PluginKind::Transform, Some(InputPlacement::Forward)) if parallelism.is_some() => {
                streamling_user_bail!(
                    "plugin '{reference_name}' reads its input stream for stream (`Forward`), so \
                     it runs as wide as its input; remove its `parallelism`"
                );
            }
            _ => {}
        }
        let partitions = PartitionRange::try_from(description.partition_count).map_err(invalid)?;
        let mut labels = collect_labels(description.labels);
        labels.sort();

        merge_metadata_tags(
            &metric_key(&app_config.application_id, reference_name),
            labels.clone(),
        );
        Ok(Some(Arc::new(PartitionedPlugin {
            kind,
            plugin_type,
            reference_name: reference_name.to_string(),
            options,
            output_schema,
            labels,
            input_placement,
            partitions,
            parallelism,
            app_config: app_config.clone(),
            committed,
            instances: tokio::sync::Mutex::new(None),
            execution_futures: Mutex::new(Vec::new()),
        })))
    }

    pub fn output_schema(&self) -> Option<SchemaRef> {
        self.output_schema.clone()
    }

    /// How many instances a source runs: its `parallelism`, else its
    /// preferred count, else 1.
    pub fn source_width(&self) -> Result<usize> {
        self.partitions
            .source_width(self.parallelism, &self.reference_name)
    }

    /// How the host places this transform's or sink's input rows before
    /// routing stream `i` to instance `i`, from the placement the plugin
    /// declared.
    ///
    /// `ByPrimaryKey` places by the node's own key only when the input has
    /// every column of it: a transform's `primary_key` describes its OUTPUT,
    /// and may name columns the plugin generates. Otherwise the upstream
    /// node's key places it. The plugin asked for keyed placement, so when
    /// neither key is in the input, planning fails rather than falling back
    /// to round-robin.
    pub fn input_placement(
        &self,
        own_key: &[String],
        upstream_key: Option<&[String]>,
        input_schema: &Schema,
    ) -> Result<Placement> {
        let in_input = |columns: &[String]| {
            !columns.is_empty()
                && columns
                    .iter()
                    .all(|column| input_schema.field_with_name(column).is_ok())
        };
        match &self.input_placement {
            None => Err(streamling_err!(
                "{} plugin '{}' has no input to place",
                self.kind,
                self.reference_name
            )),
            Some(InputPlacement::RoundRobin) => Ok(Placement::RoundRobin),
            // Round-robin without a `parallelism`, which `describe` rejects for
            // `Forward`, plans no exchange: stream `i` stays on instance `i`.
            Some(InputPlacement::Forward) => Ok(Placement::RoundRobin),
            Some(InputPlacement::ByColumns(columns)) => {
                let missing: Vec<&String> = columns
                    .iter()
                    .filter(|column| input_schema.field_with_name(column).is_err())
                    .collect();
                if !missing.is_empty() {
                    streamling_user_bail!(
                        "plugin '{}' places its input by columns {missing:?}, which are not in \
                         its input schema",
                        self.reference_name
                    );
                }
                Ok(Placement::ByKey(columns.clone()))
            }
            Some(InputPlacement::ByPrimaryKey) => {
                if in_input(own_key) {
                    return Ok(Placement::ByKey(own_key.to_vec()));
                }
                let Some(upstream_key) = upstream_key.filter(|key| in_input(key)) else {
                    streamling_user_bail!(
                        "plugin '{}' places its input by primary key, but neither its own primary \
                         key nor its upstream node's is in its input schema; configure a \
                         `primary_key` whose columns the input has",
                        self.reference_name
                    );
                };
                if !own_key.is_empty() {
                    warn!(
                        "plugin '{}': primary key column(s) {:?} are not all in its input schema; \
                         placing its input by the upstream node's key {:?} instead",
                        self.reference_name, own_key, upstream_key
                    );
                }
                Ok(Placement::ByKey(upstream_key.to_vec()))
            }
        }
    }

    /// Fails unless this node can run `partitions` instances: the width its
    /// `parallelism` asks for when set, and one it supports.
    fn check_width(&self, partitions: usize) -> Result<()> {
        let shared_input = if self.kind == PluginKind::Sink {
            format!(" ({SHARED_INPUT_WIDTH})")
        } else {
            String::new()
        };
        let reason = match self.parallelism {
            Some(parallelism) if parallelism != partitions => streamling_user_bail!(
                "plugin '{}': its parallelism is {parallelism}, but it is planned to run \
                 {partitions} streams{shared_input}",
                self.reference_name
            ),
            Some(parallelism) => format!("its parallelism is {parallelism}"),
            None if self.input_placement == Some(InputPlacement::Forward) => format!(
                "it reads its input stream for stream (`Forward`), so it runs as wide as its \
                 input: {partitions} streams"
            ),
            None => format!(
                "it is planned to run {partitions} streams; set `parallelism` to run it at a \
                 supported width{shared_input}"
            ),
        };
        self.partitions
            .check(partitions, &self.reference_name, &reason)
    }

    /// Creates one instance per partition, or returns the ones already
    /// created for this node. If any partition fails to construct or does not
    /// match the description, the instances created before it are terminated
    /// and drained, and the node has none.
    pub async fn instantiate(
        &self,
        partitions: usize,
        input_schema: Option<SchemaRef>,
    ) -> Result<Vec<PluginInstance>> {
        let mut created = self.instances.lock().await;
        if let Some(instances) = created.as_ref() {
            if instances.len() != partitions {
                return Err(streamling_err!(
                    "plugin '{}' already runs {} partitions; it cannot also run {}",
                    self.reference_name,
                    instances.len(),
                    partitions
                ));
            }
            return Ok(instances.clone());
        }
        self.check_width(partitions)?;

        let mut instances = Vec::with_capacity(partitions);
        let mut futures = Vec::with_capacity(partitions);
        for index in 0..partitions {
            let result = self.create_instance(index, partitions, input_schema.clone());
            let created_instance = match result {
                Ok(created_instance) => created_instance,
                Err(e) => {
                    roll_back(instances, futures).await;
                    return Err(e);
                }
            };
            let mismatch = self.check_for_mismatch(&created_instance);
            instances.push(created_instance.instance);
            futures.push(created_instance.execution);
            if let Err(e) = mismatch {
                roll_back(instances, futures).await;
                return Err(e);
            }
        }

        self.execution_futures
            .lock()
            .expect("execution futures lock poisoned")
            .extend(futures);
        *created = Some(instances.clone());
        Ok(instances)
    }

    /// The execution futures of every instance created so far, each paired
    /// with its instance key. Taken once, by the run loop.
    pub fn take_execution_futures(&self) -> Vec<(String, ExecutionFuture)> {
        std::mem::take(
            &mut *self
                .execution_futures
                .lock()
                .expect("execution futures lock poisoned"),
        )
    }

    fn create_instance(
        &self,
        index: usize,
        partitions: usize,
        input_schema: Option<SchemaRef>,
    ) -> Result<CreatedInstance> {
        let key = partition_instance_name(&self.reference_name, index as u32);
        let create = require_plugin(&self.plugin_type)?
            .create_partitioned()
            .ok_or_else(|| {
                streamling_err!(
                    "plugin '{}' can no longer create partition instances",
                    self.plugin_type
                )
            })?;
        let channels = create_channels_for_plugin(&self.app_config, &self.plugin_type);
        let mut result = create(
            self.plugin_type.to_string().into_c(),
            input_schema.map(Into::into).into_c(),
            PluginOptions::new(self.options.clone()),
            PluginInstanceContext {
                reference_name: self.reference_name.as_str().into(),
                partition_index: index as u32,
                partition_count: partitions as u32,
            },
            create_plugin_async_runtime(Handle::current()),
            create_plugin_state_backend_config(
                &self.app_config,
                &self.reference_name,
                self.committed.as_ref(),
            ),
            channels.clone(),
        )
        .into_rust()
        .map_err(|e| streamling_err!("Plugin creation failed for {key}: {:?}", e))?;
        let restorable = result.take_restorable();

        register_plugin_instance(&key, channels.clone());
        let (execution, exit) = track_exit(Box::pin(
            result
                .execution_future
                .map(|r| r.into_rust().map_err(|msg| msg.into_string())),
        ));
        let mut labels = collect_labels(result.labels);
        labels.sort();
        Ok(CreatedInstance {
            instance: PluginInstance {
                key: key.clone(),
                channels: Arc::new(channels),
                exit,
                restorable,
            },
            execution: (key, execution),
            output_schema: result.output_schema.into_option().map(Into::into),
            labels,
        })
    }

    /// Every instance must produce what the node described: downstream nodes
    /// were planned against that schema, and its labels are already merged
    /// into the node's metrics.
    fn check_for_mismatch(&self, created: &CreatedInstance) -> Result<()> {
        let key = &created.instance.key;
        if self.kind == PluginKind::Transform
            && self.committed.is_some()
            && !created.instance.restorable
        {
            return Err(stateful_transform(&self.reference_name, &self.plugin_type));
        }
        let fields = |schema: &Option<SchemaRef>| schema.as_ref().map(|s| s.fields().clone());
        if fields(&created.output_schema) != fields(&self.output_schema) {
            return Err(streamling_err!(
                "plugin instance {key} produces a different output schema than its node described"
            ));
        }
        if created.labels != self.labels {
            return Err(streamling_err!(
                "plugin instance {key} declares different labels ({:?}) than its node described ({:?}); \
                 labels identify the node, so they must not vary per partition",
                created.labels,
                self.labels
            ));
        }
        Ok(())
    }
}

struct CreatedInstance {
    instance: PluginInstance,
    execution: (String, ExecutionFuture),
    output_schema: Option<SchemaRef>,
    labels: Vec<(String, String)>,
}

/// Terminates instances created before a failure and waits, bounded, for
/// them to exit.
async fn roll_back(instances: Vec<PluginInstance>, futures: Vec<(String, ExecutionFuture)>) {
    {
        let mut registry = PLUGIN_INSTANCE_REGISTRY
            .write()
            .expect("plugin instance registry lock poisoned");
        for instance in &instances {
            registry.remove(&instance.key);
        }
    }
    let to_terminate = instances
        .iter()
        .map(|i| (i.key.clone(), (*i.channels).clone()))
        .collect();
    if let Err(e) = terminate_plugins(to_terminate, Some(ROLLBACK_DRAIN_BOUND)) {
        warn!("Failed to terminate rolled-back plugin instances: {e}");
    }
    let drained = futures::future::join_all(futures.into_iter().map(|(key, future)| async move {
        if let Err(e) = future.await {
            warn!("Rolled-back plugin instance {key} exited with an error: {e}");
        }
    }));
    if tokio::time::timeout(ROLLBACK_DRAIN_BOUND, drained)
        .await
        .is_err()
    {
        warn!(
            "Rolled-back plugin instances did not exit within {:?}",
            ROLLBACK_DRAIN_BOUND
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plugin::test_plugins::{
        self, FAIL_CREATE_AT, LEGACY_SINK, MAXIMUM, MINIMUM, MISLABEL_AT, NODE, PLACEMENT,
        PREFERRED, SINK, SOURCE, SOURCE_PARTITION_COLUMN, TRANSFORM, log,
    };
    use abi_stable::std_types::{RNone, RSome};
    use streamling_plugin::PluginPartitionCount;

    fn options(node: &str, extra: &[(&str, &str)]) -> HashMap<String, String> {
        extra
            .iter()
            .chain(&[(NODE, node)])
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    fn app_config() -> AppConfig {
        AppConfig::load().expect("embedded config must load")
    }

    fn describe_sink(node: &str, extra: &[(&str, &str)]) -> Arc<PartitionedPlugin> {
        describe_node(node, SINK, PluginKind::Sink, extra, None)
    }

    fn describe_node(
        node: &str,
        plugin_type: &str,
        kind: PluginKind,
        extra: &[(&str, &str)],
        parallelism: Option<usize>,
    ) -> Arc<PartitionedPlugin> {
        test_plugins::install();
        PartitionedPlugin::describe(
            &app_config(),
            node,
            plugin_type,
            kind,
            Some(test_plugins::source_schema()),
            options(node, extra),
            parallelism,
            None,
        )
        .unwrap()
        .expect("the test plugin is partition-capable")
    }

    fn names(columns: &[&str]) -> Vec<String> {
        columns.iter().map(|c| c.to_string()).collect()
    }

    fn keys(instances: &[PluginInstance]) -> Vec<String> {
        instances.iter().map(|i| i.key.clone()).collect()
    }

    fn registered(key: &str) -> bool {
        PLUGIN_INSTANCE_REGISTRY.read().unwrap().contains_key(key)
    }

    /// Sends Terminate through the instance registry, the way teardown does,
    /// and waits for every dispatcher to exit.
    async fn terminate_and_drain(plugin: &PartitionedPlugin, instances: &[PluginInstance]) {
        let entries: Vec<(String, PluginChannels)> = {
            let mut registry = PLUGIN_INSTANCE_REGISTRY.write().unwrap();
            instances
                .iter()
                .map(|i| (i.key.clone(), registry.remove(&i.key).unwrap()))
                .collect()
        };
        terminate_plugins(entries, None).unwrap();
        for (key, future) in plugin.take_execution_futures() {
            future
                .await
                .unwrap_or_else(|e| panic!("instance {key} failed: {e}"));
        }
    }

    fn range(minimum: u32, maximum: Option<u32>, preferred: Option<u32>) -> Result<PartitionRange> {
        PartitionRange::try_from(PluginPartitionCount {
            minimum,
            maximum: maximum.map_or(RNone, RSome),
            preferred: preferred.map_or(RNone, RSome),
        })
    }

    #[test]
    fn invalid_partition_counts_are_rejected() {
        assert!(range(0, None, None).is_err(), "zero minimum");
        assert!(range(4, Some(2), None).is_err(), "maximum below minimum");
        assert!(
            range(2, Some(4), Some(1)).is_err(),
            "preferred below minimum"
        );
        assert!(
            range(2, Some(4), Some(5)).is_err(),
            "preferred above maximum"
        );
        assert!(range(2, Some(4), Some(3)).is_ok());
    }

    #[test]
    fn source_width_prefers_explicit_then_preferred_then_one() {
        let preferring_three = range(1, Some(8), Some(3)).unwrap();
        assert_eq!(preferring_three.source_width(Some(5), "src").unwrap(), 5);
        assert_eq!(preferring_three.source_width(None, "src").unwrap(), 3);
        assert_eq!(
            range(1, None, None)
                .unwrap()
                .source_width(None, "src")
                .unwrap(),
            1
        );
    }

    #[test]
    fn source_width_outside_the_range_is_rejected() {
        let err = range(2, Some(4), None)
            .unwrap()
            .source_width(Some(8), "src")
            .unwrap_err();
        assert!(err.to_string().contains("between 2 and 4"), "{err}");

        let err = range(2, None, None)
            .unwrap()
            .source_width(None, "src")
            .unwrap_err();
        assert!(
            err.to_string().contains("at least 2"),
            "the fallback width of 1 must be validated too: {err}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn single_stream_ids_describe_as_none() {
        test_plugins::install();
        let describe = |parallelism| {
            PartitionedPlugin::describe(
                &app_config(),
                "legacy",
                LEGACY_SINK,
                PluginKind::Sink,
                Some(test_plugins::source_schema()),
                options("legacy", &[]),
                parallelism,
                None,
            )
        };
        assert!(describe(None).unwrap().is_none());
        assert!(describe(Some(1)).unwrap().is_none());

        let err = describe(Some(2)).unwrap_err().to_string();
        assert!(err.contains(LEGACY_SINK), "{err}");
        assert!(err.contains("parallelism 2"), "{err}");
    }

    /// A sink that shares its input with wider siblings is planned at their
    /// width, but its instances, and the per-partition state behind them, are
    /// what its own `parallelism` asked for.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_node_runs_only_the_width_its_parallelism_asks_for() {
        let sink = describe_node("fixed_width", SINK, PluginKind::Sink, &[], Some(4));

        let err = sink
            .instantiate(8, Some(test_plugins::source_schema()))
            .await
            .unwrap_err()
            .to_string();

        assert!(err.contains("parallelism is 4"), "{err}");
        assert!(err.contains("8"), "{err}");
        assert!(sink.take_execution_futures().is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn placement_by_columns_needs_them_in_the_input() {
        let schema = test_plugins::source_schema();
        let by_columns = describe_node(
            "placed_by_columns",
            TRANSFORM,
            PluginKind::Transform,
            &[(PLACEMENT, SOURCE_PARTITION_COLUMN)],
            None,
        );
        assert_eq!(
            by_columns.input_placement(&[], None, &schema).unwrap(),
            Placement::ByKey(names(&[SOURCE_PARTITION_COLUMN]))
        );

        let by_missing = describe_node(
            "placed_by_missing_columns",
            TRANSFORM,
            PluginKind::Transform,
            &[(PLACEMENT, "missing")],
            None,
        );
        let err = by_missing
            .input_placement(&[], None, &schema)
            .unwrap_err()
            .to_string();
        assert!(err.contains("missing"), "{err}");
    }

    /// A transform's `primary_key` describes its OUTPUT, so a key naming a
    /// column the plugin generates cannot place its input; the upstream key
    /// places it instead.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn placement_by_primary_key_falls_back_to_the_upstream_key() {
        let transform = describe_node(
            "placed_by_upstream_key",
            TRANSFORM,
            PluginKind::Transform,
            &[(PLACEMENT, "by_primary_key")],
            None,
        );

        let placement = transform
            .input_placement(
                &names(&["id", "generated"]),
                Some(&names(&["id"])),
                &test_plugins::source_schema(),
            )
            .unwrap();

        assert_eq!(placement, Placement::ByKey(names(&["id"])));
    }

    /// The plugin asked for keyed placement; distributing round-robin instead
    /// would silently break whatever per-key state it keeps.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn placement_by_primary_key_never_falls_back_to_round_robin() {
        let transform = describe_node(
            "placed_by_unusable_key",
            TRANSFORM,
            PluginKind::Transform,
            &[(PLACEMENT, "by_primary_key")],
            None,
        );

        let err = transform
            .input_placement(&names(&["generated"]), None, &test_plugins::source_schema())
            .unwrap_err()
            .to_string();

        assert!(err.contains("placed_by_unusable_key"), "{err}");
        assert!(err.contains("primary key"), "{err}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn placement_round_robin_needs_no_key() {
        let transform = describe_node(
            "placed_round_robin",
            TRANSFORM,
            PluginKind::Transform,
            &[(PLACEMENT, "round_robin")],
            None,
        );

        assert_eq!(
            transform
                .input_placement(&[], None, &test_plugins::source_schema())
                .unwrap(),
            Placement::RoundRobin
        );
    }

    /// `Forward` must never reach an exchange: round-robin with no
    /// `parallelism` plans none, and `describe` refuses one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn placement_forward_plans_no_exchange_and_refuses_a_parallelism() {
        let forward = &[(PLACEMENT, "forward")];
        let transform = describe_node("forward", TRANSFORM, PluginKind::Transform, forward, None);
        assert_eq!(
            transform
                .input_placement(&[], None, &test_plugins::source_schema())
                .unwrap(),
            Placement::RoundRobin
        );

        for parallelism in [1, 4] {
            test_plugins::install();
            let err = PartitionedPlugin::describe(
                &app_config(),
                "forward_widened",
                TRANSFORM,
                PluginKind::Transform,
                Some(test_plugins::source_schema()),
                options("forward_widened", forward),
                Some(parallelism),
                None,
            )
            .unwrap_err()
            .to_string();
            assert!(err.contains("forward_widened"), "{err}");
            assert!(err.contains("remove its `parallelism`"), "{err}");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn placement_forward_is_for_transforms_only() {
        test_plugins::install();
        let err = PartitionedPlugin::describe(
            &app_config(),
            "forward_sink",
            SINK,
            PluginKind::Sink,
            Some(test_plugins::source_schema()),
            options("forward_sink", &[(PLACEMENT, "forward")]),
            None,
            None,
        )
        .unwrap_err()
        .to_string();

        assert!(err.contains("invalid description"), "{err}");
        assert!(err.contains("share one exchange"), "{err}");
    }

    /// A `Forward` transform cannot be widened or narrowed to a width it
    /// supports, so the error must not suggest a `parallelism`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn placement_forward_runs_as_wide_as_its_input() {
        let transform = describe_node(
            "forward_too_wide",
            TRANSFORM,
            PluginKind::Transform,
            &[(PLACEMENT, "forward"), (MAXIMUM, "2")],
            None,
        );

        let err = transform
            .instantiate(3, Some(test_plugins::source_schema()))
            .await
            .unwrap_err()
            .to_string();

        assert!(err.contains("as wide as its input: 3 streams"), "{err}");
        assert!(!err.contains("set `parallelism`"), "{err}");
        assert!(transform.take_execution_futures().is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn description_reports_the_declared_constraints() {
        test_plugins::install();
        let source = PartitionedPlugin::describe(
            &app_config(),
            "described_source",
            SOURCE,
            PluginKind::Source,
            None,
            options("described_source", &[(PREFERRED, "3")]),
            None,
            None,
        )
        .unwrap()
        .unwrap();

        assert_eq!(source.source_width().unwrap(), 3);
        assert!(source.input_placement.is_none());
        assert_eq!(
            source.output_schema().unwrap().fields(),
            test_plugins::source_schema().fields()
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn creates_one_instance_per_partition() {
        let sink = describe_sink("one_per_partition", &[]);

        let instances = sink
            .instantiate(3, Some(test_plugins::source_schema()))
            .await
            .unwrap();

        assert_eq!(
            keys(&instances),
            [
                "one_per_partition[0]",
                "one_per_partition[1]",
                "one_per_partition[2]"
            ]
        );
        for (index, key) in keys(&instances).iter().enumerate() {
            let context = log(key).context.expect("instance was created");
            assert_eq!(context.reference_name.as_str(), "one_per_partition");
            assert_eq!(context.partition_index as usize, index);
            assert_eq!(context.partition_count, 3);
            assert!(registered(key), "{key} must be in the instance registry");
        }
        terminate_and_drain(&sink, &instances).await;
        for key in keys(&instances) {
            assert!(log(&key).terminated, "{key} must receive Terminate");
        }
    }

    /// Shared scans and multiple consumers plan a node more than once; the
    /// node must still run exactly one instance per partition.
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn instances_are_created_once_per_node() {
        let sink = describe_sink("created_once", &[]);
        let schema = Some(test_plugins::source_schema());

        let first = sink.instantiate(2, schema.clone()).await.unwrap();
        let second = sink.instantiate(2, schema.clone()).await.unwrap();

        assert_eq!(keys(&first), keys(&second));
        assert_eq!(sink.take_execution_futures().len(), 2);
        assert!(
            sink.instantiate(3, schema).await.is_err(),
            "one node cannot run at two widths"
        );
        terminate_and_drain(&sink, &first).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn unsupported_width_is_rejected() {
        let sink = describe_sink("too_wide", &[(MINIMUM, "2"), (MAXIMUM, "2")]);

        let err = sink
            .instantiate(3, Some(test_plugins::source_schema()))
            .await
            .unwrap_err();

        assert!(err.to_string().contains("exactly 2"), "{err}");
        assert!(sink.take_execution_futures().is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn failed_partition_rolls_back_created_instances() {
        let sink = describe_sink("rolled_back", &[(FAIL_CREATE_AT, "2")]);

        let err = sink
            .instantiate(4, Some(test_plugins::source_schema()))
            .await
            .unwrap_err();

        assert!(
            err.to_string().contains("creation failed on purpose"),
            "{err}"
        );
        for key in ["rolled_back[0]", "rolled_back[1]"] {
            assert!(log(key).terminated, "{key} must be terminated");
            assert!(!registered(key), "{key} must leave the instance registry");
        }
        assert!(sink.take_execution_futures().is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn instance_must_match_the_description() {
        let sink = describe_sink("mislabeled", &[(MISLABEL_AT, "1")]);

        let err = sink
            .instantiate(2, Some(test_plugins::source_schema()))
            .await
            .unwrap_err();

        assert!(err.to_string().contains("labels"), "{err}");
        assert!(
            log("mislabeled[0]").terminated,
            "the first instance is rolled back"
        );
        assert!(
            log("mislabeled[1]").terminated,
            "the mismatched instance is rolled back"
        );
    }
}
