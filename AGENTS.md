# Streamling Development Guide

Streamling is a Rust-based data processing engine built on Arrow and DataFusion. It reads from sources (Kafka), applies transforms (SQL, HTTP, WASM), and writes to sinks (Postgres, ClickHouse, Kafka, SQS, webhook, etc.).

## Project Layout

```
crates/
├── streamling/              # Main binary
├── streamling-core/         # Core topology, operators, pipeline engine
├── streamling-config/       # Pipeline YAML parsing and configuration
├── streamling-connectors/   # Table providers (sources/sinks)
├── streamling-plugin/       # FFI-based plugin system
├── streamling-state/        # State backend (checkpointing)
├── streamling-flink-compat/ # Flink state compatibility
└── streamling-e2e/          # End-to-end test framework (see crates/streamling-e2e/AGENT.md)

plugin_examples/             # Example plugins (basic, low_level)
scripts/                     # k3s setup/teardown scripts
```

## Command Runner (just)

All common tasks use `just`. Run `just --list` to see everything.

| Command               | Purpose                                            |
| --------------------- |----------------------------------------------------|
| `just build`          | Build the workspace                                |
| `just fix`            | Auto-fix cargo issues                              |
| `just lint`           | Format + clippy for the main workspace             |
| `just test`           | Run unit tests                                     |
| `just env-setup`      | Spin up k3s with Postgres, Kafka, ClickHouse, etc. |
| `just env-status`     | Check k3s cluster health                           |
| `just env-teardown`   | Tear down k3s cluster                              |
| `just e2e-test`       | Build + run all e2e tests                          |
| `just e2e-test-debug` | E2e tests with full output                         |
| `just e2e-list`       | List available e2e tests                           |

## Development Workflow

### After every task

1. Run `just fix` to auto-fix warnings and issues.
2. Run `just lint` to verify formatting and clippy pass.

### Fixing a bug

1. Write a **unit test** that reproduces the issue first.
2. Watch it fail.
3. Implement the fix — keep the change as small and easy to understand as possible.
4. Verify the test passes.
5. Run `just fix && just lint`.

### Adding a feature

1. Prefer unit tests for quick iteration during development.
2. If the feature involves pipeline-level behavior (source -> transform -> sink), add an **e2e test** once the implementation is complete.
3. Run `just fix && just lint`.

### Before pushing

Check that CI/CD has passed for the PR:

```bash
gh pr checks 494   # use the relevant PR number
```

## Testing Strategy

### Unit tests (preferred for iteration)

```bash
just test                       # Run all unit tests
cargo test -p streamling-core   # Run tests for a specific crate
```

Unit tests are fast and should be the first choice for verifying logic changes.

### E2E tests (always run locally)

E2E tests exercise the full `streamling` binary as a black box against real infrastructure (Kafka, Postgres, ClickHouse, SQS via ElasticMQ) running in a local k3s cluster.

**E2E tests must always be created and run locally before pushing.** They are the final verification that a pipeline-level change works end-to-end.

```bash
# First time: set up the local k3s environment
just env-setup

# Run all e2e tests
just e2e-test

# Run a specific test
just e2e-test test_basic_postgres_sink

# Run with full debug output
just e2e-test-debug

# Use debug build (faster compile, slower runtime)
PROFILE=debug just e2e-test
```

See `crates/streamling-e2e/AGENT.md` for detailed guidance on writing e2e tests (test patterns, resource isolation, available helpers).

## Pipeline YAML

Pipelines are defined in YAML with three sections: `sources`, `transforms`, and `sinks`. The `transforms` key is **always required**, even if empty (`transforms: {}`).

```yaml
sources:
  my_source:
    type: kafka
    topic: my_topic
    starting_offsets: earliest
    primary_key: id
    telemetry:
      event_time:
        column: block_timestamp
        unit: seconds
      labels:
        tier: critical
        dataset: v2.evm.blocks

transforms: {}

sinks:
  my_sink:
    type: postgres
    from: my_source
    table: output_table
    schema: public
    primary_key: id
    on_conflict: update
```

### `telemetry` block (optional)

Every source, transform, and sink accepts an optional `telemetry` block:

- **`event_time`** — column that carries the record's event time; drives `streamling_event_time_watermark_milliseconds` and `streamling_event_time_lag_milliseconds` series. `unit` required for integer columns (`seconds`, `milliseconds`, `microseconds`).
- **`labels`** — map of `key: value` identity labels attached to every metric this node emits; on `node_wait`, a label named `state` or `downstream_id` is replaced by the metric's own tag. Use for dataset identity, tier/team tagging, destination tagging.

Label constraints (enforced at config load):

| Rule | Reason |
|------|--------|
| Max 20 labels per node | Each label is a Prometheus dimension; unbounded maps blow up storage. |
| Keys match `^[a-zA-Z_][a-zA-Z0-9_]*$` | Prometheus label-name grammar. |
| Keys cannot start with `__` | Prometheus reserves that prefix for internal use. |
| Keys cannot be `id`, `topology_node_type`, `operator_type`, `service_instance_id` | These collide with built-in metric dimensions. |
| Keys cannot shadow a node kind's per-type tag | `topic` and `partition` on Kafka sources (`topic` on Kafka sinks), `table` on ClickHouse/Postgres, `url` on webhooks, `type` on plugins, `language` on script transforms. Hybrid sources reserve `table`, `topic` and `partition`. Overriding would silently replace the real identity on every emitted metric. |
| Values max 256 bytes, no control characters (except tab) | A raw newline in a value can corrupt Prometheus scrape output. |

**Precedence when labels collide with plugin-declared labels:** plugin wins, and a WARN log names the colliding key and both values. Plugins are authoritative about their own identity (`chain_slug`, `topic`, etc.); YAML cannot override them, but the WARN surfaces misconfigurations rather than letting them go silent.

**Hybrid sources:** `telemetry.labels` on a hybrid source automatically propagate to both the bounded and unbounded phase-child metric series — declare them once on the parent.

### Node-wait metric (starved / busy / blocked)

A node's time is exported as one counter, `streamling_node_wait_milliseconds_total`, split by a **`state`** tag into the three states of the utilization triad. Together they localize a bottleneck at a glance:

> **Measurement model:** `blocked` is measured at async polling/channel
> boundaries, not as downstream service latency. Prefetch, bounded queues, and
> concurrency can move observed wait between `blocked`, `starved`, and adjacent
> edges. Read [`docs/node-wait-measurement-model.md`](docs/node-wait-measurement-model.md)
> before changing buffering, connector scheduling, or plugin channels.

| State | Series | Meaning |
|-------|--------|---------|
| **starved** | `node_wait{state="starved"}` | waiting for input: upstream, or new data from a source's external system |
| **busy** | `node_wait{state="busy"}` | this node's own work: the CPU/service bottleneck |
| **blocked** | `node_wait{state="blocked", downstream_id=...}` | held back by a specific downstream consumer |

Who measures each state:

| Node | starved | busy |
|------|---------|------|
| SQL transform | `WrappingExec` input poll minus the subtree's own DataFusion compute, which runs in the `CheckpointableExec` forwarder task | that compute (`OwnWork`), plus the wrapper's per-batch work (below) |
| Handler / WASM / plugin transform | `TaskWaitMeter`: the task's input await | `TaskWaitMeter`: task time outside input and send awaits |
| Kafka / ClickHouse / file / hybrid source | `TaskWaitMeter`: broker wait, failure backoff, idle file poll | `TaskWaitMeter`: fetch and decode, and the Kafka offset commit / file progress persist on finalize |
| Plugin source | `WrappingExec` input poll (the plugin's fetch and decode run out of process, so it is never split) | the wrapper's per-batch work only |
| Sink | `WrappingDataSink` input poll | time the connector holds a batch before it asks for the next one |

A `WrappingExec` that does not claim the meter times its own work on each delivered batch (row metrics, markers, side outputs, live inspect), from the end of the input wait to the yield, as `busy`. For a claiming operator that work pauses the task's send wait and is in no state.

A task-decoupled operator must claim the `TaskWaitMeter` (`telemetry/task_wait.rs`) its wrapper installs in the `TaskContext`, and bracket its input waits (`next`, `wait_input`), sends (`send`), and waits on the sinks (`untimed`, in no state); otherwise its work reads as `starved`. Its send wait is the edge's `blocked`, except while the wrapper itself works on a batch (side outputs): that pause is in no state. An operator that runs inner sources one after another reserves the meter (`TaskWaitMeter::reserve`) and lets each claim it in turn. The inner sources' own `WrappingExec`s share that reserved meter and emit no `node_wait`, so a hybrid source's whole triad is under its YAML name. The hybrid driver times its normalize work (`busy`) and edge sends (`blocked`) through the `ReservedMeter` that `reserve` returns.

Every series is a `NodeTime` (`telemetry/node_time.rs`): a process-wide flusher reports open spans every second, so a stalled wait shows while it lasts. An input wait pauses when the input wakes the task (`telemetry/wake_timed.rs`, switched in the waker so it shows live), not when a prefetching consumer (`ready_chunks`) polls again: the gap is that consumer's `busy` (sink) or the edge's `blocked`. Whole milliseconds are emitted and the sub-millisecond remainder carries.

Every `node_wait` series carries `id=<node>`, `state`, and `downstream_id` (empty for `starved`, `busy`, and unresolved `blocked`). Each partition of a node adds into the same series, so a node with N partitions can accrue N seconds per second: compare states as ratios, not as absolute rates.

> **`elapsed_compute` compatibility.** A `WrappingExec` node still records its input poll time per delivered batch as `elapsed_compute`, as on `main`, so existing latency panels keep their meaning. A SQL transform's observation is its subtree compute only (one without subtree metrics records poll time). The poll-time observation is temporary (STRM-6760): it goes once dashboards read `state="busy"` and a batch counter. Do not derive busy from `elapsed_compute`; use `state="busy"`. Sink `elapsed_compute` is connector-recorded service time.

**`blocked`** is modeled as a property of an **edge** (`producer → consumer`): the `downstream_id` names the consumer, so a linear chain is a sequence of single edges and a fan-out is several edges. The core invariant is **exactly one blocked emitter per edge**:

- A single-downstream node's `WrappingExec` emits its one edge (`id=self, downstream_id=the_consumer`), measured as yield→resume suspension. When the node's operator claims the `TaskWaitMeter`, the wrapper hands that series to the meter and the edge is measured as the task's output send wait instead. A channel operator that does not claim it (`CheckpointableExec`, `PluginSourceExec`) keeps yield→resume, and its task works on while the wrapper is blocked until its channel fills.
- A **fan-out producer** (feeding a multi-sink or scan-sharing `BroadcastStream`) has its `WrappingExec` blocked emission **suppressed**; the `BroadcastStream` emits one edge per consumer (`id=producer, downstream_id=each_consumer`), measured as blocked-send time on each consumer's channel. `each_consumer` is the **immediate** downstream: for a multi-sink fan-out that is each terminal sink; for a scan-sharing fan-out that is each consuming transform reading the shared source (falling back to the sink only when a sink reads the shared source directly, with no transform in between).

Because only one of these emitters (wrapper yield→resume, task output send, `BroadcastStream` send) ever times a given edge, no single edge is ever counted twice, and `... by (downstream_id)` is always the correct per-consumer signal. A fan-out producer sends to all consumers concurrently (`join_all`), so its per-edge blocked spans overlap: for the producer's own blocked time take the slowest edge, `max by (id) (sum by (id, downstream_id) (rate(...)))`. The only `downstream_id=""` blocked series is a rare fallback where a linear node's downstream name can't be resolved.

**`streamling_node_empty_batches_total`** counts zero-row data batches a `WrappingExec` emitted. A zero-row batch that carries checkpoint messages is control traffic and is not counted. A node with a rising empty count and flat `output_rows` runs but moves no rows. A source-level `filter` runs between the source's `SourceInput` wrapper (`node_wait`, empty batches: pre-filter) and its `SourceOutput` wrapper (`output_rows`: post-filter), so the batches it empties count on the consumer, and its compute is the consumer's `starved`; check the source's filter before blaming the consumer. A `SideOutputExec` between the two wrappers runs the side outputs: dynamic tables and plugins before the filter, `table`s after it. Their work counts as `SourceInput`'s. Each stream banks this count and sends it with `node_wait`: once per second, and when the stream ends or is dropped.

Blocked attribution is stamped by the `DownstreamAttributionRule` physical-optimizer pass (`optimizer.rs`); scan-sharing producers are suppressed at construction (they are unreachable by the pass).

### Startup phase metric

`streamling_startup_phase_duration_milliseconds` is a histogram of how long each startup phase took, tagged by `phase` (`telemetry/startup.rs`). It uses the shared duration buckets (100ms to 1h).

| `phase` | Labels | From | To |
|---------|--------|------|----|
| `plugin_load` | none | plugin manifest resolution (when `plugin.manifest` is set) starts | `load_and_initialize_plugins_with_manifest` returns |
| `build_sources` | none | `build_source_providers` starts | every source provider is built |
| `plan` | none | source registration starts | every sink's physical plan is built |
| `total_to_execute` | none | `main` starts | the sink futures start to be driven |
| `kafka_assignment` | `id` | `subscribe` | the rebalance that first gives the instance a partition |
| `kafka_assignment_wait` | `id` | that rebalance | the startup wait for the assignment returns |
| `kafka_state_read` | `id` | the startup wait for the assignment returns | the state backend read of the assigned partitions' offsets returns |
| `kafka_seek` | `id` | seek to the state or configured offsets starts | it returns |
| `first_batch` | `id` | the source's `SourceInput` stream starts | its first batch with rows |

The process phases record once per start, each as it ends (the ones that end before the metrics recorder exists record when it is created), so a start that fails during planning still reports the phases before it. The four Kafka phases are contiguous, from `subscribe` to the end of the seek. The source phases record once per stream: a source with parallelism N records N observations. A hybrid source records `first_batch` on its own id only.

## Key Architecture Concepts

- **Arrow RecordBatches** flow between operators as the internal data format.
- **DataFusion** provides the SQL engine for transforms and table providers for sources/sinks.
- **Checkpointing** persists Kafka offsets and operator state for exactly-once semantics.
- **Plugin system** uses FFI (`cdylib` + `abi_stable`) to load external sources, sinks, and transforms at runtime.

## Common Pitfalls

- **Tests hang**: Add `batch_size: 1` to sink config and `env("STREAMLING__RECORD_BATCH_SIZE", "1")` to pipeline opts.
- **k3s not running**: Run `just env-status` to check, `just env-setup` to start.
- **Linker issues with nextest on macOS**: Set `export DYLD_LIBRARY_PATH="$HOME/.rustup/toolchains/1.89.0-aarch64-apple-darwin/lib/rustlib/aarch64-apple-darwin/lib:$DYLD_LIBRARY_PATH"`.

## Code Review Rules

Each rule has a severity: Block (must fix before merge), Recommend (should fix), Minor (nit).

### Convention Rules

| Rule ID  | Severity  | Rule                                                                                  |
| -------- | --------- | ------------------------------------------------------------------------------------- |
| CONV-001 | Block     | Bug fix PRs MUST include a failing unit test that reproduces the issue                |
| CONV-002 | Block     | `just fix && just lint` must pass (no clippy warnings with `-D warnings`)             |
| CONV-004 | Recommend | Pipeline-level features should have an e2e test                                       |
| CONV-005 | Recommend | Changes should be minimal and easy to understand — prefer small, focused PRs          |
| CONV-006 | Minor     | Commit messages should use conventional format (`feat:`, `fix:`, `chore:`, etc.)      |

### Rust Rules

| Rule ID  | Severity  | Rule                                                                                  |
| -------- | --------- | ------------------------------------------------------------------------------------- |
| RUST-001 | Block     | No `.unwrap()` in non-test production code — use `?`, `.expect("reason")`, or handle  |
| RUST-002 | Block     | `unsafe` blocks must have a `// SAFETY:` comment explaining soundness                 |
| RUST-003 | Recommend | Prefer `StreamlingError` over `anyhow::Error` for public APIs                        |
| RUST-004 | Recommend | New public APIs should have doc comments                                              |
| RUST-005 | Minor     | Avoid `clone()` where a reference or `Cow` would suffice                              |

### Connector Rules (kafka, clickhouse, postgres)

| Rule ID  | Severity  | Rule                                                                                  |
| -------- | --------- | ------------------------------------------------------------------------------------- |
| CONN-001 | Block     | Connection errors must be retriable (`StreamlingError::retriable`)                    |
| CONN-002 | Recommend | New sink configs should use `#[serde(deny_unknown_fields)]`                           |
| CONN-003 | Recommend | Resource cleanup (connections, cursors) must happen in `Drop` impls or explicit close |

### Pipeline / Topology Rules

| Rule ID  | Severity  | Rule                                                                                  |
| -------- | --------- | ------------------------------------------------------------------------------------- |
| PIPE-001 | Block     | Arrow schema changes must be backward-compatible or versioned                         |
| PIPE-002 | Recommend | New transforms must handle empty `RecordBatch`es gracefully                           |
| PIPE-003 | Recommend | Checkpoint-related changes must preserve exactly-once semantics                       |
