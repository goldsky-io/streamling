# Streamling reference

Run your first pipeline with the [quick start](../README.md#quick-start).

- [Quick start with an older CLI](#quick-start-with-an-older-cli)
- [Common patterns](#common-patterns)
- [Development setup](#development-setup)
- [Engine SQL functions](sql-udfs.md)
- [Topology](#topology)
  - [Sources](#sources)
  - [Transforms](#transforms)
  - [Sinks](#sinks)
- [Dynamic Tables](#dynamic-tables)
- [Tables](#tables)
- [Side Outputs](#side-outputs)
- [Checkpointing](#checkpointing)
- [State Backends](#state-backends)
- [Error Handling](#error-handling)
- [Upsert Semantics](#upsert-semantics)
- [Plugin System](#plugin-system)
  - [Install plugins from npm](#install-plugins-from-npm)
  - [Load local libraries](#load-local-libraries)
  - [Community plugins](#community-plugins)
  - [Building Plugins](#building-plugins)
- [Profiling](#profiling)
- [Benchmarking](#benchmarking)
- [Telemetry and Metrics](#telemetry-and-metrics)

## Quick start with an older CLI

If you installed Streamling with the [macOS and Linux installer](https://www.streamling.dev/install.sh) and `streamling --help` doesn't list `init`, download the same [starter files](../crates/streamling/quickstart/) into a new directory and run the demo.

```bash
mkdir my-demo && (
  cd my-demo || exit 1
  base=https://raw.githubusercontent.com/goldsky-io/streamling/main/crates/streamling/quickstart
  for file in config.yaml pipeline.yaml data/transactions.csv; do
    curl -fsSL --create-dirs "$base/$file" -o "$file" || exit 1
  done
  streamling pipeline.yaml --validate && streamling pipeline.yaml
)
```

The [quick start](../README.md#quick-start) shows the expected results. To change the filter and run it again, first run `cd my-demo`.

## Common patterns

Each pipeline defines `sources`, `transforms`, and `sinks`. Use `transforms: {}` to send records directly from a source to a sink.

Streamling runs on a single node. To [scale out a Kafka source](#scaling-a-kafka-source), split the topic partitions across replicas and share their checkpoint storage.

| Flow                                 | Stages                                                                                                       | What the runtime provides                                                                                   |
| ------------------------------------ | ------------------------------------------------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------- |
| Plugin → SQL → handler → WASM → sink | plugin source + sql + [HTTP handler](#http-handler-transform) + [WASM](#webassembly-script-transform) + sink | Ordered processing and at-least-once delivery through all stages. See [Plugin examples](#plugin-examples). |
| Plugin → plugin → sink               | custom source + custom transform + custom sink                                                               | Same guarantees on fully custom I/O (e.g. poll an API, apply domain logic, push to a partner system)        |
| Kafka → plugin transform → sink      | built-in source + plugin transform + built-in sink                                                           | Built-in source convenience + custom compute (decoding, external lookups, multi-record logic)               |
| Multi-source via hybrid              | bounded backfill in a datalake + live stream through kafka                                                   | Phase-ordered processing with checkpoint continuity. See [Hybrid Source](#hybrid-source).                   |
| Kafka → SQL → Postgres        | source + sql + postgres sink      | Simple movement and filter with no custom logic. See [Kafka Source](#kafka-source), [SQL Transform](#sql-transform), [Postgres Sink](#postgres-sink).         |
| ClickHouse → Postgres (batch) | clickhouse source + postgres sink | One-time or job-mode backfill. See [ClickHouse Source](#clickhouse-source).                                                                                   |
| Kafka → WASM → webhook        | source + script + webhook sink    | Lightweight scripted transform, push to an API. See [WebAssembly Script Transform](#webassembly-script-transform), [Webhook (HTTP) Sink](#webhook-http-sink). |
| Backfill then stream          | hybrid source + transforms + sink | Historical backfill then live streaming. See [Hybrid Source](#hybrid-source).                                                                                 |

### Plugin examples

Plugin ids appear as the `type` in pipeline YAML (`namespace.operator_name`). The examples below are building blocks of custom data flows. Each plugin stage is where custom logic lives, while the runtime wires them into the topology and applies the same checkpointing and delivery rules as built-in operators. They use the bundled [`basic_plugin`](../plugin_examples/basic/); swap in your own plugin ids for production pipelines.

**Custom source**: generate or poll data the runtime doesn't have a built-in connector for:

```yaml
sources:
  orders:
    type: basic_plugin.random_source # e.g. acme_api.orders_source in production
    max_rows: 10000
    record_batch_size: 1000
transforms:
  filtered:
    type: sql
    primary_key: id
    sql: SELECT * FROM orders WHERE num_field > 100
sinks:
  pg_orders:
    type: postgres
    from: filtered
    schema: public
    table: orders
    primary_key: id
```

**Custom transform**: enrich or reshape records between built-in operators:

```yaml
sources:
  raw_events:
    type: kafka
    topic: raw.events
    primary_key: id
transforms:
  enriched:
    type: basic_plugin.filter_transform # e.g. enrichment.normalize_events in production
    from: raw_events
sinks:
  pg_events:
    type: postgres
    from: enriched
    schema: public
    table: events
    primary_key: id
```

**Custom sink**: write to a destination without a built-in connector:

```yaml
sources:
  raw_events:
    type: kafka
    topic: app.events
    primary_key: id
transforms: {}
sinks:
  partner_out:
    type: print_sink # e.g. partner_api.webhook_sink in production
    from: raw_events
    options:
      mode: batch
```

**Community plugins are available in the [streamling-community-plugins](https://github.com/goldsky-io/streamling-community-plugins) repository — see [Including Plugins](#including-plugins) for setup**.

## Development setup

Install [Rust and Cargo](https://www.rust-lang.org/learn/get-started) and [OpenSSL](https://formulae.brew.sh/formula/openssl@3).
From the repository root, build the CLI and check the available commands.

```bash
cargo build --locked -p streamling
target/debug/streamling --help
```

To use this build for the [quick start](../README.md#quick-start) or [plugin installation](#install-plugins-from-npm),
run `export PATH="$PWD/target/debug:$PATH"` from the repository root before changing directories.

For development, install [just](https://github.com/casey/just) and run `just --list` to see all commands.
The local k3s setup also uses [kubectl](https://kubernetes.io/docs/tasks/tools/install-kubectl-macos/).
The recommended IDE is [RustRover](https://www.jetbrains.com/rust/).

```bash
just build      # Build the project
just test       # Run unit tests
just lint       # Format and lint the project
just fix        # Auto-fix cargo issues
```

### Using k3s for Local Development

For a production-like environment, you can use k3d (k3s in Docker):

1. Run the setup script:

   ```bash
   ./scripts/k3s-setup.sh
   ```

   This creates a k3d cluster with PostgreSQL, ClickHouse, Redpanda (Kafka), and Prometheus.

2. Source the environment variables:

   ```bash
   source infra/local-k8s/env.sh
   ```

3. Verify services are running:

   ```bash
   kubectl get pods -n streamling-e2e
   ```

To tear down the cluster:

```bash
k3d cluster delete streamling-e2e
```

Default configuration is compiled into the binary (from
`crates/streamling-config/default_config.yaml`), so `streamling` runs as a standalone binary with no external files.
You can override the defaults by placing a `config.yaml` in the working directory, or using environment variables.
The repo root ships a `config.yaml` with local-development overrides (docker-compose hosts, throwaway credentials),
so running from the repo root behaves like local development always has.
The format of environment variables is the following: `STREAMLING__<property_name>`. If a property is nested,
use an additional double underscore (`__`) to separate the levels, for example
`STREAMLING__EXTERNAL_HTTP_HANDLER__TRIGGER_MAX_COUNT`. Precedence is: embedded defaults < `config.yaml` < environment
variables.

To run an e2e test (requires k3s cluster running):

```bash
cargo test -p streamling-e2e --test print_sink
```

Recommended environment variables when running locally:

- `RUST_LOG=debug`. Seeing debug logs is essential.
- `STREAMLING__PIPELINE_DEFINITION_LOCATION=pipeline.yaml`. You can switch between existing sample pipelines (or create
  your own).

## Topology

For functions available to SQL transforms, see the [engine SQL function reference](sql-udfs.md): Streamling's
own functions, the Flink-compatible string and JSON functions, and `dynamic_table_check`.
Plugin-provided SQL functions depend on which plugins the deployment loads.

As you'll see below, all sources, transforms and sinks can be abstracted as nodes exchanging Arrow's `RecordBatch`es
using `SendableRecordBatchStream`. Most sources and transforms have a concept of an internal buffer, which is used to
accumulate `RecordBatch`es before passing them to the next operator. This is done to improve performance. The buffer
size is configurable via the `internal_buffer_size` parameter.

### Sources

Sources return a `SendableRecordBatchStream` as a result.

#### Kafka Source

The Kafka source allows consuming data from Kafka topics using Avro (with Schema Registry integration) or JSON
serialization. It's implemented as a custom DataFusion Table Provider (`TableProvider`) with the following key features:

- **Schema Management**:
  - For Avro, automatically fetches and converts Avro schemas from Schema Registry to Arrow schemas.
  - For JSON, uses the input schema declared in the source's `schema` field (Schema Registry is not used).
- **Message Processing**:
  - Converts Avro- or JSON-encoded messages to Arrow `RecordBatch`es.
    - The size of the batches is controlled by the `record_batch_size` and `record_batch_interval_ms` parameters.
    - A sink or transform that rebatches also flushes a batch at `max_batch_bytes` (`STREAMLING__MAX_BATCH_BYTES`, default 64 MiB, must stay under 2 GiB), counted with string and binary values copied out per row, so wide rows cannot grow a batch without bound below its `batch_size`.
  - Adds operation type column (`_gs_op`) to track INSERT/UPDATE/DELETE operations (see `Upsert Semantics` section
    below). The operation type is determined by the `dbz.op` header value.
  - Tombstone records (null/empty payloads, e.g. CDC deletes-as-tombstones) are **not supported** in any format
    and fail the source. Represent deletes with a non-empty payload plus a `dbz.op=d` header instead.

##### Scaling a Kafka source

`parallelism` sets the number of consumers per instance (default 1). Each consumer feeds one output partition.
**Total parallelism across the consumer group must stay within the topic's partition count.**
Count all running and starting replicas, including overlap during rollouts. Streamling caps consumers per
process when it can read the partition count. A consumer without a partition can wait indefinitely at startup
because Streamling retries the initial fetch after each timeout.

For a four-partition topic, use this source on each of two replicas. Stop one replica before starting its replacement
so the group stays within four consumers.

```yaml
sources:
  raw_events:
    type: kafka
    topic: app.events
    parallelism: 2
    starting_offsets: earliest
```

Use the same source name (`raw_events`) and `kafka_source.consumer_group_id` on both replicas. Each replica
[checkpoints independently](#checkpointing). To resume partitions on a new replica, point both replicas at the
same durable state backend (for example, the same PostgreSQL state table) and use the same `application_id`.
At startup, Streamling reads [offsets from that state](#usage-with-kafka-source-checkpoints) and ignores
broker-committed group offsets. When the group rebalances, a partition that stays in the process, on the same or
another of its `parallelism` instances, is read on from where it stopped. A partition that moves to another replica is
read from the offset that the group committed last, or from its saved offset if the group has none. That can replay
records, so make sink writes idempotent.

In a pipeline with [tables](#tables) on a plugin backend, the source assigns its partitions itself, a fixed share to
each of its `parallelism` instances: a table holds the instance whose checkpoint marker arrives first until the others
sent theirs, and a consumer group can't rebalance while one of its members is held. So a second pod reads all
partitions too, instead of sharing them. Offsets are still committed to the group, and new partitions are found every 5
minutes.

##### Kafka message formats and connection settings

**JSON format.** Set `data_format: json` (the default is `avro`) and declare the input schema as a `column → type` map.
Each Kafka message payload is treated as a single UTF-8 JSON object (one row); Schema Registry is not used.

```yaml
sources:
  raw_events:
    type: kafka
    topic: app.events
    data_format: json
    schema:
      id: int64
      name: string
      amount: float64
```

Supported type names match Arrow's (`int8`..`int64`, `uint8`..`uint64`, `float32`/`float64`, `string`, `boolean`,
`timestamp`, etc.). Decimals are written as `decimal128(precision, scale)` or `decimal256(precision, scale)`; the bare
names `decimal128`/`decimal256` (alias `decimal`) default to `(38, 9)`. All declared columns are nullable. If the
payload does not already contain `_gs_op`, it is added from the `dbz.op` header (defaulting to insert), exactly as for
Avro.

**Connection settings** — override the embedded defaults (local Kafka and Schema Registry) with these environment variables:

| Environment variable | Default | Description |
| --- | --- | --- |
| `STREAMLING__KAFKA_SOURCE__BROKERS` | `localhost:9092` | Comma-separated bootstrap broker list |
| `STREAMLING__KAFKA_SOURCE__SECURITY_PROTOCOL` | `plaintext` | Kafka security protocol (e.g. `plaintext`, `ssl`, `sasl_plaintext`, `sasl_ssl`) |
| `STREAMLING__KAFKA_SOURCE__SASL_MECHANISM` | _(unset)_ | SASL mechanism (applied when the protocol contains `sasl`) |
| `STREAMLING__KAFKA_SOURCE__SASL_USERNAME` | _(unset)_ | SASL username |
| `STREAMLING__KAFKA_SOURCE__SASL_PASSWORD` | _(unset)_ | SASL password |
| `STREAMLING__KAFKA_SOURCE__SCHEMA_REGISTRY_URL` | `http://localhost:18081` | Schema Registry URL (required for Avro) |
| `STREAMLING__KAFKA_SOURCE__SCHEMA_REGISTRY_USERNAME` | _(unset)_ | Schema Registry basic-auth username |
| `STREAMLING__KAFKA_SOURCE__SCHEMA_REGISTRY_PASSWORD` | _(unset)_ | Schema Registry basic-auth password |
| `STREAMLING__KAFKA_SOURCE__CONSUMER_GROUP_ID` | _(unset)_ | Consumer group id (coordinates scaling across instances) |
| `STREAMLING__KAFKA_SOURCE__CLIENT_ID` | _(unset)_ | Kafka client id |

#### Hybrid Source

A hybrid source runs one or more **bounded** phases followed by an **unbounded** phase. Bounded phases read a finite dataset (e.g. a ClickHouse table for backfill) and finish; the unbounded phase (e.g. Kafka) then takes over for live streaming.

With `STREAMLING__JOB_MODE=true` (or `job_mode: true` in `config.yaml`), the pipeline terminates after all bounded phases complete instead of transitioning to the unbounded phase. All sources in the pipeline must be hybrid sources when job mode is enabled.

A job-mode run exits 0 only when every source finished its range. If SIGTERM/SIGINT (e.g. pod eviction) stops it first, it drains, checkpoints, and exits non-zero; rerunning with the same application id resumes from the last checkpoint.

Sample configuration:

```yaml
sources:
  orders:
    type: hybrid
    bounded_sources:
      - source_type: clickhouse
        table_name: orders_archive
    unbounded_source:
      source_type: kafka
      topic: orders_live
      start_at: earliest
    primary_key: id
```

Connection settings for each phase come from the same environment variables as the standalone [ClickHouse Source](#clickhouse-source) (bounded phases) and [Kafka Source](#kafka-source) (unbounded phase).

#### ClickHouse Source

A standalone ClickHouse source reads a table in paginated chunks and terminates when the table is fully consumed — a bounded source suitable for batch pipelines.

```yaml
sources:
  ch_orders:
    type: clickhouse
    table_name: orders
    primary_key: id
```

**Connection settings** — override the embedded defaults with these environment variables:

| Environment variable | Default | Description |
| --- | --- | --- |
| `STREAMLING__CLICKHOUSE_SOURCE__URL` | `http://localhost:8123` | ClickHouse HTTP endpoint |
| `STREAMLING__CLICKHOUSE_SOURCE__USER` | `default` | Username |
| `STREAMLING__CLICKHOUSE_SOURCE__PASSWORD` | _(empty)_ | Password |
| `STREAMLING__CLICKHOUSE_SOURCE__DATABASE` | `default` | Database name |
| `STREAMLING__CLICKHOUSE_SOURCE__PAGE_SIZE` | `10000000` | Rows fetched per pagination chunk |

#### File Source

Reads files from a local path or object store (`s3://`, `gs://`) into the pipeline. Formats: `csv`, `json` (newline-delimited / NDJSON — aliases `ndjson`, `jsonl`), `parquet`, `avro`. The schema is inferred at startup. Because file reads are append-only, a constant `_gs_op = 'i'` column is synthesized when the data doesn't already carry one.

**Layouts** — all of the following work in both modes below:

- flat directories,
- plain nested subfolders (read recursively),
- Hive-style partition directories (`…/dt=2024-01-01/`), whose `key=value` columns (e.g. `dt`) are inferred and added to the schema.

The `mode` field selects between two modes (default **continuous**):

**Bounded** — lists the matching files once at startup, reads them to EOF, and the pipeline terminates on its own (so it works with `STREAMLING__JOB_MODE=true`).

```yaml
sources:
  events:
    type: file
    path: s3://my-bucket/events/
    format: parquet
    primary_key: id
    mode:
      type: bounded
```

**Continuous** (default) — keeps polling `path` every `poll_interval`, ingesting newly-arrived files; never self-terminates.

```yaml
sources:
  events:
    type: file
    path: /data/events/
    format: csv
    primary_key: id
    mode:
      type: continuous
      poll_interval: 10s   # optional; defaults to 5s
```

`parallelism` reads newly discovered files across that many output partitions (default 1), which transforms and sinks inherit. The partitions share one queue of discovered files and one listing per `poll_interval`; rows from different files interleave across partitions.

**Sources of tables.** A [`table`](#tables) keeps the version of a key that arrives last. So a source whose rows reach one reads one file at a time, in path order in bounded mode and in `(last_modified, path)` order in continuous mode, and `parallelism` defaults to 1 in both. A higher `parallelism` logs a warning: its partitions read files at the same time, so an older file can overwrite the rows of a newer one, unless each key stays in one file.

With tables on a plugin backend, or a [`postgres_aggregate`](#postgres-aggregation-sink) sink, a checkpoint can fall within a file. It then saves how many of the file's rows were sent before it, and a restart continues after them. If the file changed in the meantime, the restart reads it again from its start and logs a warning, so don't rewrite files in place.

**Discovery semantics & caveats (continuous mode).** Discovery is **polling-based** and tracked with a **scalar `last_modified` watermark** plus a small set of paths already ingested at that exact timestamp. Understand these limits before relying on it:

- Each poll lists the path and ingests every file whose object `last_modified` is **greater than** the watermark, plus any file **sharing the watermark's exact timestamp** that hasn't been ingested yet — so new files landing in the same second the watermark sits on are not lost (common with second-granularity object-store mtimes). The watermark then advances to the newest `last_modified` seen, and its boundary set resets when a newer timestamp appears.
- **Files with an older timestamp can be missed.** Any file that becomes visible with a `last_modified` **strictly below** the current watermark is skipped permanently — there is no per-file bookkeeping below the boundary.
- **Updated files are reprocessed.** A rewritten file is re-ingested if its new `last_modified` reaches or exceeds the watermark. Reprocessed rows are emitted as inserts (`_gs_op = 'i'`) at the moment.
- **Deletions are not detected** — removing a file has no effect on already-ingested data.
- **At-least-once across restarts.** The watermark (and its boundary set) is persisted to the state backend only on a checkpoint **finalize** (mirroring the Kafka source). On restart the source reloads the last finalized watermark and re-reads any files that had not finalized, so downstream may see duplicates (deduplicated by `primary_key` + an upsert sink). Partitions finish files out of order, so the watermark advances only over files committed in `(last_modified, path)` order; files committed past one still being read are persisted alongside it and skipped on restart.
- Idle polls emit empty heartbeat batches so checkpoint markers keep propagating even when no new files arrive.

For guaranteed no-miss discovery, ensure new data always lands as immutable, newly-named files whose `last_modified` never goes backwards (atomic writes), or use **bounded** mode for one-shot reads.

**Credentials** for `s3://` / `gs://` come from the standard environment (`AWS_*`, `GOOGLE_APPLICATION_CREDENTIALS`, etc.) — there are no `STREAMLING__` overrides for the file source, and only `s3`/`s3a`/`gs` remote schemes are supported.

### Transforms

All transforms except the SQL one are implemented as custom DataFusion operators (`UserDefinedLogicalNode` +
`ExtensionPlanner` + `ExecutionPlan`). They accept `ExecutionPlan` (which is converted to a `SendableRecordBatchStream`)
as input and construct a new `SendableRecordBatchStream` as an output.

#### SQL Transform

The SQL transform allows executing SQL queries on input streams.

- **DataFusion Integration**:
  - Uses DataFusion's built-in SQL parser and analyzer.
  - Leverages DataFusion's query optimization capabilities.
  - SQL queries are converted to logical plans.

- **Query Support**:
  - Supports standard SQL SELECT statements.
  - Input streams can be referenced by their reference names.
  - Allows filtering, projections, and column transformations. NOTE: stateful operations (e.g. joins and aggregations)
    have been explicitly disabled. They can be enabled when a proper distributed shuffle is supported.
  - A subquery cannot read a source or a transform: not in `IN (SELECT ...)` or `EXISTS`, and not as a value with a
    `LIMIT`. A subquery that gives one value from constants works. Write constants as a list (`k IN (1, 2)`), and keep the
    values of another node in a [dynamic table](#dynamic-tables) for `dynamic_table_check`, or in a [table](#tables) for
    the [lookups](#lookups).

The transformation preserves the streaming nature of the data while allowing SQL-based modifications to the record
contents. Each input batch is processed through the SQL query and produces a corresponding output batch.

Sample configuration:

```yaml
transforms:
  filtered_events:
    type: sql
    sql: SELECT id, event_type, amount, _gs_op FROM raw_events WHERE amount > 0
    primary_key: id
```

`preserve_identifier_case: true` keeps the case of unquoted identifiers and resolves them case-sensitively, as Flink SQL
does, for pipelines migrated from Mirror: `SELECT x AS camelCase` outputs `camelCase`, not `camelcase`, and
`SELECT Amount` no longer finds a column `amount`. Function names stay case-insensitive. A later transform that reads
a mixed-case name from an earlier one also needs the option (or quoted names). Default: `false`.

#### HTTP Handler Transform

The HTTP Handler transform allows sending records to an external HTTP endpoint for processing. The transformed data is
then returned to the pipeline. It's implemented as a custom DataFusion operator (`ExternalHandlerExec`) with the
following key features:

- **Request Processing**:
  - Can send records individually or in batches.
  - Supports configurable batching with `external_http_handler.trigger_max_count` parameter.
  - Converts Arrow `RecordBatch`es to JSON before sending.
  - Handles retries for transient failures using exponential backoff.
  - Automatic timeout handling for requests.
  - Supports HTTP headers customization.

- **Schema Management**:
  - Allows dynamic schema modification through overrides.
  - Can add new fields, modify existing field types, or remove fields.
  - A SQL transform that reads the handler sees the columns after the overrides.
  - Preserves nullability constraints from the original schema.

- **Response Handling**:
  - Converts JSON responses back to Arrow `RecordBatch`es.
  - Supports two payload envelope versions (0 and 1) for different formatting needs.
  - Can operate in output-optional mode where responses are ignored (it's used for the Webhook sink).

- **Batching and Performance**:
  - Uses non-blocking I/O.
  - Supports concurrent request execution with configurable buffer size (via `external_http_handler.buffer_size`
    parameter).
  - Integrates with Streamling's checkpointing system.

- **Destination Guard** (applies to the HTTP handler transform and the Webhook sink):
  - Off by default. With `external_http_handler.block_private_destinations: true`, requests to loopback, private,
    link-local, shared, multicast, or reserved addresses are refused, whether the URL names an IP directly, a host that
    resolves to one, or a redirect target. A refusal fails the node instead of being retried.
  - `external_http_handler.allowed_private_hosts` (list or comma-separated string) exempts exact host names.

Sample configuration:

```yaml
transforms:
  enriched_accounts:
    type: handler
    from: raw_accounts
    url: http://localhost:8087/enrich
    one_row_per_request: false
    primary_key: id
```

#### WebAssembly Script Transform

The WebAssembly script transformation allows executing custom JavaScript code using WebAssembly for each record in the
input stream. It's implemented as a custom DataFusion operator (`WasmRunnerExec`) with the following key features:

- **Runtime Environment**: Uses Extism's [js-pdk](https://github.com/extism/js-pdk) to execute JavaScript code in a
  sandboxed WebAssembly environment.
- **Record Processing**:
  - Converts Arrow `RecordBatch`es to JSON strings.
  - Executes the provided JavaScript code for each record.
  - Uses JavaScript's `eval` function within the WebAssembly sandbox.
  - Converts the results back to Arrow `RecordBatch`es.
- **Batching**:
  - Processes multiple records in a batch for better performance.
  - Uses newline character as a separator between records.
  - Maintains checkpointing for reliable processing.
- **Language Support**:
  - Supports any valid **browser** JavaScript and TypeScript (no Node APIs).
  - TypeScript is transpiled to JavaScript in runtime using [swc](https://swc.rs/).

The transformation preserves the schema of the input stream while allowing modifications to the record contents. Each
record is passed to the JavaScript code as an object, and the code must return an object that will be converted back to
the Arrow format: the changed input (`return input`), a copy of it (`return {...input, tier: 'premium'}`) or a new one.

Sample configuration:

```yaml
transforms:
  updated_account:
    type: script
    from: raw_accounts
    language: javascript
    script: >
      function process(input) {
        input.tier = input.amount > 1000 ? 'premium' : 'standard';
        input.status = input.status + '_processed';
        return input;
      }
    primary_key: id
```

Note: `script` field accepts any valid **browser** JavaScript or TypeScript snippet inside a `process` function with a
single `input` argument. The input record is passed as `input` argument, and the transformed record must be returned
from the function.

An integer that a JavaScript number does not hold exactly (beyond ±(2^53 - 1)) is a `BigInt` in `input`. A script can
return a `BigInt` for any integer column.

A value that the script returns unchanged, under the same column name and type, is the value of the input, also where
the script sees less of it: a timestamp or a date is a number of milliseconds in `input`, a decimal a number, a map a
list of `[key, value]` pairs, and binary data a `Uint8Array`. A number that the script itself writes to a timestamp
column counts in the unit of that column (microseconds for `Timestamp(Microsecond)`), not in milliseconds, also inside a
list or struct that it changes.

**Batching**: `batch_size` accumulates that many rows per execution stream before invoking the script, and
`batch_flush_interval` (e.g. `1s`) caps how long a partially filled batch waits before the script is invoked anyway.
With `batch_size` set and no interval given, it defaults to `1s` — that default is specific to `script` transforms;
`handler` and `plugin` transforms leave the interval unset. Omit `batch_size` to invoke the script on each
upstream batch as it arrives, with no accumulator in between.

### Sinks

All sinks are implemented as custom DataFusion Table Providers (`TableProvider`) returning a `DataSinkExec`. Sinks
accept `SendableRecordBatchStream` as input. Streamling supports several sink types for outputting processed data.
All sinks support checkpointing to ensure reliable data processing.

#### Print Sink

Prints records to stdout in JSON format. Each record is prefixed with its row kind (INSERT/UPDATE/DELETE). Useful for
debugging and development.

Sample configuration:

```yaml
sinks:
  sink:
    type: print
    from: filtered_events
```

The sampling rate is configurable via `STREAMLING__PRINT_SINK__SAMPLE_EVERY` (default: `1`, prints every record; set to `N` to print only every Nth record).

#### Blackhole Sink

Discards all records without performing any operation. Useful for testing or when you want to measure throughput without
actual output.

Sample configuration:

```yaml
sinks:
  blackhole_events:
    type: blackhole
    from: raw_events
```

#### Webhook (HTTP) Sink

Sends records to an HTTP endpoint as JSON payloads. Supports batching and customization options.

See the `HTTP Handler Transform` section for more info.

Sample configuration:

```yaml
sinks:
  webhook_accounts:
    type: webhook
    from: updated_account
    url: http://localhost:8087/notify
```

#### Postgres Sink

The Postgres sink creates the destination table if it doesn't exist. To save the filtered transactions from the
[quick start](../README.md#quick-start), replace the `sinks` section of `pipeline.yaml` with the following block.
Set the connection details below before running the pipeline.

```yaml
sinks:
  postgres_transactions:
    type: postgres
    from: large_transactions
    schema: public
    table: large_transactions
    primary_key: id
    on_conflict: update
```

Running the demo again updates the same transaction IDs. With a `primary_key`, the sink keeps the last row per key
in each batch by default. Set `deduplicate: false` to disable [batch deduplication](#batch-deduplication).

For versioned data, set `conditional_upsert_column` to an integer column such as `vid` (Mirror's `conditionalUpsertColumn`).
The highest version per key wins within a batch. Ties go to the later row, including deletes. An upsert or delete
only changes a stored row if the incoming version is at least as high as the stored version. If the input lacks
the column, the setting has no effect.

**Connection settings** — override the embedded defaults with these environment variables:

| Environment variable | Default | Description |
| --- | --- | --- |
| `STREAMLING__POSTGRES_SINK__HOST` | `127.0.0.1` | Database host |
| `STREAMLING__POSTGRES_SINK__PORT` | `5432` | Database port |
| `STREAMLING__POSTGRES_SINK__USER` | `graph-node` | Username for authentication |
| `STREAMLING__POSTGRES_SINK__PASS` | _(empty)_ | Password for authentication |
| `STREAMLING__POSTGRES_SINK__DB` | `postgres` | Database name |
| `STREAMLING__POSTGRES_SINK__SSLMODE` | `disable` | SSL mode (`disable`, `allow`, `prefer`, `require`, `verify-ca`, `verify-full`) |

**Per-sink connections** — two `postgres` sinks in one pipeline can write to two
different databases. Prefix a sink's connection with
`STREAMLING__POSTGRES_SINK_CONNECTIONS__<SINK_NAME>__`, where `<SINK_NAME>` is
the sink's key in `sinks:` with non-alphanumeric characters replaced by `_`; any
field left unset falls back to the table above, and a sink with no entry uses it
verbatim. For the sample above:

```
STREAMLING__POSTGRES_SINK_CONNECTIONS__POSTGRES_TRANSACTIONS__HOST=payments.example.com
STREAMLING__POSTGRES_SINK_CONNECTIONS__POSTGRES_TRANSACTIONS__DB=payments
```

Behavior for wide / arbitrary-precision decimals (`decimal_arb`):

- Wide integers and high-precision decimals are represented by the `decimal_arb` extension type (a `LargeBinary` Arrow column carrying canonical `(precision, scale)` metadata; it superseded the dedicated `u256`/`i256` types). A `decimal_arb(p, s)` column is created in Postgres as `NUMERIC(p, s)` (e.g. wide blockchain integers land as `NUMERIC(78, 0)`).
- During writes the sink serializes each value to its canonical decimal string so Postgres parses it into the `NUMERIC` column losslessly. Within SQL, `decimal_arb_to_string(col)` produces that same textual form.
- If an existing destination table has incompatible types (e.g., insufficient precision or non-numeric), the sink errors instead of coercing or dropping data.

#### Postgres Aggregation Sink

The PostgreSQL aggregation sink enables real-time aggregations directly in PostgreSQL using database triggers. Data flows into a landing table, and a trigger function automatically maintains aggregated values in a separate aggregation table.

- **Landing Table**: Stores raw records in append-only mode with a composite primary key (`primary_key` + `_gs_op`).
- **Deduplication**: each batch is collapsed to the latest row per `primary_key` before it reaches the landing table;
  set `deduplicate: false` to disable that (see `Batch Deduplication` below).
- **Aggregation Table**: Stores aggregated results, updated incrementally by the trigger.
- **Operation Handling**: For `sum`, `count`, and `avg`, delete operations negate values. `count` also correctly handles updates (contributes 0 to the count). `min` and `max` do not support deletes or updates (use only for insert-only streams).

Sample configuration:

```yaml
sinks:
  balances:
    type: postgres_aggregate
    from: transfers
    schema: finance
    landing_table: transfer_log
    agg_table: account_balances
    primary_key: transfer_id
    batch_flush_interval: 1s
    batch_size: 100
    group_by:
      account:
        type: text
    aggregate:
      balance:
        from: amount
        fn: sum
```

Column configuration:

- `group_by`: Defines grouping columns (composite key for the aggregation table).
- `aggregate`: Defines aggregation columns. At least one is required. Supported functions: `sum`, `count`, `avg`, `min`, `max`.
- `from`: Source column name (defaults to the key name if omitted).
- `type`: Optional PostgreSQL type override (e.g., `numeric(30,5)`).

When no grouping columns are defined (global aggregation), a sentinel `key` column is added automatically.

For `avg`, the sink stores two columns (`<name>_sum` and `<name>_count`) to support incremental updates.

The sink uses the same PostgreSQL connection parameters as the regular Postgres sink.

**Deduplication and Data Management:**

The landing table uses append-only mode with a composite primary key (`primary_key` + `_gs_op`). The trigger only counts inserts. When a row comes again with the same key and operation as a landed one, there are two cases:

- It is a replay of the landed row. The sink updates that row (`ON CONFLICT DO UPDATE`), and nothing is counted.
- It is a new row, for example because a reorg deleted and inserted the key again. The same statement first deletes the landed row, so the new one counts. The sink takes a row for a new one if this run wrote the landed row before the last finalized checkpoint, or if an earlier run wrote it and another operation on the key came since.

A different operation on the same key, such as a delete after an insert, is a row of its own.

- **Replays.** After a crash or a kill, a source reads the rows since its last saved position again. The landing table still holds those, so the aggregates stay exact. When checkpoint N is finalized, the sink deletes the rows from before checkpoint N-2.
- **ClickHouse sources**, also those of a hybrid source, read their unfinished page again. The aggregates stay exact if the sink takes a page within two checkpoints. The default page is 10 million rows, so set `STREAMLING__CLICKHOUSE_SOURCE__PAGE_SIZE` lower or `STREAMLING__CHECKPOINT_INTERVAL_SEC` higher for a big backfill.
- **Rows of an earlier run** stay until the replay writes them again. Those that no replay reaches, about three checkpoints' worth per hard kill, are deleted one hour after the first rows of the new run.
- `_gs_checkpoint_epoch` holds the time at which the row's checkpoint epoch began, in Unix nanoseconds. An odd number marks a row that a restart read again. Earlier versions wrote the epoch's number; their rows are treated as rows of an earlier run.
- **Files.** A file source that feeds this sink saves how many rows of a file it sent, so a restart continues within the file. For that it reads one file at a time per partition and doesn't skip Parquet row groups by the pipeline's filters. If the file changed in the meantime, the restart reads it again from its start, and its rows that left the landing table count twice.

A row that arrives again after the landing table let go of it counts again: a new application ID or a deleted state backend that starts the source over, a producer that sends an old row again, or a state backend that couldn't save positions for more than two checkpoints before a crash. To start over, drop both tables.

**Limitations:**

- **SUM/AVG do not support updates**: These functions cannot correctly handle updates because they would need the old value to compute the delta. Updates are treated as new values, causing incorrect results. Use `sum` and `avg` only with insert/delete streams.
- **COUNT supports all operations**: Inserts add +1, updates add 0 (no change), deletes add -1.
- **MIN/MAX do not support deletes or updates**: These functions cannot retract values without rescanning the entire landing table. Use only with insert-only streams.
- **Quick repeats of a key don't count**: a key that is deleted and inserted again within about one checkpoint is not counted again; after a restart, the same goes for a key whose insert and delete were both in the last checkpoints before the stop.

##### Examples

**Multiple aggregations with type override:**

```yaml
sinks:
  market_stats:
    type: postgres_aggregate
    from: trades
    schema: trading
    landing_table: trade_log
    agg_table: market_stats
    primary_key: trade_id
    group_by:
      market:
        type: varchar(100)
    aggregate:
      trade_count:
        fn: count
      total_volume:
        from: volume
        fn: sum
        type: numeric(30,5)
      avg_price:
        from: price
        fn: avg
```

**Global aggregation (no GROUP BY):**

```yaml
sinks:
  totals:
    type: postgres_aggregate
    from: events
    schema: analytics
    landing_table: event_log
    agg_table: global_totals
    primary_key: event_id
    aggregate:
      total_count:
        fn: count
```

**Generated Trigger Example:**

The sink automatically creates the trigger function and trigger. Here's an example of the generated SQL:

```sql
CREATE OR REPLACE FUNCTION "finance"."transfer_log_to_account_balances_fn"()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
  INSERT INTO "finance"."account_balances" ("account", "balance")
  SELECT new_table."account" AS "account",
         SUM(CASE WHEN new_table."_gs_op" = 'd' THEN -new_table."amount"
                  ELSE new_table."amount" END) AS "balance"
  FROM new_table
  GROUP BY new_table."account"
  ON CONFLICT ("account")
  DO UPDATE SET "balance" = "finance"."account_balances"."balance" + EXCLUDED."balance";
  RETURN NULL;
END;
$$;

DROP TRIGGER IF EXISTS "transfer_log_to_account_balances_trigger" ON "finance"."transfer_log";
CREATE TRIGGER "transfer_log_to_account_balances_trigger"
AFTER INSERT ON "finance"."transfer_log"
REFERENCING NEW TABLE AS new_table
FOR EACH STATEMENT
EXECUTE FUNCTION "finance"."transfer_log_to_account_balances_fn"();
```

#### Kafka Sink

The Kafka sink allows emitting data to Kafka topics using Avro serialization with Schema Registry integration. It's
implemented as a custom DataFusion Table Provider (`TableProvider`) with the following key features:

- **Schema Management**: Automatically converts Arrow schemas into Avro schemas, registers them with the Schema Registry.
  The order of the columns with lists of structs gives the structs their Avro names. On an existing topic, don't change
  this order, and add new columns of this kind after the others: the Schema Registry can refuse the schema otherwise.
- **Message Processing**:
  - Converts Arrow `RecordBatch`es to Avro-encoded messages.
  - Adds operation type column (`_gs_op`) to track INSERT/UPDATE/DELETE operations (see `Upsert Semantics` section
    below) as a message header with the `dbz.op` key.
- **Deduplication**: when a `primary_key` is set, each batch is collapsed to the latest row per key before it is
  produced; set `deduplicate: false` to disable that (see `Batch Deduplication` below). Message keying is unaffected.

Kafka Sink uses
high-level [FutureProducer](https://docs.rs/rdkafka/latest/rdkafka/producer/future_producer/struct.FutureProducer.html)
to create and write records. The producer is flushed at the end of every batch.

Sample configuration:

```yaml
sinks:
  custom_kafka_sink:
    type: kafka
    topic: custom_topic
    topic_partitions: 10
    from: updated_account
    data_format: avro
```

**Connection settings** — override the embedded defaults with these environment variables:

| Environment variable | Default | Description |
| --- | --- | --- |
| `STREAMLING__KAFKA_SINK__BROKERS` | `localhost:9092` | Comma-separated bootstrap broker list |
| `STREAMLING__KAFKA_SINK__SECURITY_PROTOCOL` | `plaintext` | Kafka security protocol (e.g. `plaintext`, `ssl`, `sasl_plaintext`, `sasl_ssl`) |
| `STREAMLING__KAFKA_SINK__SASL_MECHANISM` | _(unset)_ | SASL mechanism (applied when the protocol contains `sasl`) |
| `STREAMLING__KAFKA_SINK__SASL_USERNAME` | _(unset)_ | SASL username |
| `STREAMLING__KAFKA_SINK__SASL_PASSWORD` | _(unset)_ | SASL password |
| `STREAMLING__KAFKA_SINK__SCHEMA_REGISTRY_URL` | `http://localhost:18081` | Schema Registry URL (required for Avro) |
| `STREAMLING__KAFKA_SINK__SCHEMA_REGISTRY_USERNAME` | _(unset)_ | Schema Registry basic-auth username |
| `STREAMLING__KAFKA_SINK__SCHEMA_REGISTRY_PASSWORD` | _(unset)_ | Schema Registry basic-auth password |
| `STREAMLING__KAFKA_SINK__CLIENT_ID` | _(unset)_ | Kafka client id |

#### ClickHouse Sink

The ClickHouse sink writes records to a ClickHouse table over the HTTP interface. The destination table must already exist; the sink reads its schema and sorting keys at startup rather than creating the table.

- **Upsert Semantics**: INSERT/UPDATE/DELETE operations are derived from the `_gs_op` column (see `Upsert Semantics` section below). With `append_only_mode: true` (the default), the sink targets a `ReplacingMergeTree(insert_time, is_deleted)` table and derives the `is_deleted`/`insert_time` columns automatically. With `append_only_mode: false`, it uses `INSERT` for upserts and `ALTER TABLE ... DELETE` for deletes.
- **Compression**: INSERT request bodies are compressed with zstd by default. gzip and lz4 are also available. The global default comes from `clickhouse_sink.compression`/`clickhouse_sink.compression_level` and can be overridden per sink with the `compression` and `compression_level` fields.
- **Deduplication**: each batch is collapsed to the latest row per `primary_key` before writing. Set `deduplicate: false` for append-only tables whose rows are deltas rather than states (e.g. `SummingMergeTree`) — see `Batch Deduplication` below.
- **Batching**: `batch_size` rows are accumulated per INSERT, flushed early after `batch_flush_interval`. Both are optional per sink and fall back to `clickhouse_sink.batch_size` (100000) and `clickhouse_sink.batch_flush_interval` (`1s`). Larger batches dominate ClickHouse INSERT throughput — 100k rows measured ~12x the rows/s of a 1k batch on row-heavy backfills — so lower them only for latency-sensitive or memory-constrained pipelines. `parallelism` splits each batch into that many concurrent INSERTs of `batch_size / parallelism` rows.

Sample configuration:

```yaml
sinks:
  ch_output:
    type: clickhouse
    from: filtered_events
    table: test_output
    primary_key: id
    compression: gzip # optional, overrides clickhouse_sink.compression
```

**Connection settings** — override the embedded defaults with these environment variables:

| Environment variable | Default | Description |
| --- | --- | --- |
| `STREAMLING__CLICKHOUSE_SINK__URL` | `http://localhost:8123` | ClickHouse HTTP endpoint |
| `STREAMLING__CLICKHOUSE_SINK__USER` | `default` | Username |
| `STREAMLING__CLICKHOUSE_SINK__PASSWORD` | _(empty)_ | Password |
| `STREAMLING__CLICKHOUSE_SINK__DATABASE` | `default` | Database name |
| `STREAMLING__CLICKHOUSE_SINK__COMPRESSION` | `zstd` | Wire compression for INSERTs (`none`, `gzip`, `zstd`, or `lz4`); the per-sink `compression` field overrides it |
| `STREAMLING__CLICKHOUSE_SINK__COMPRESSION_LEVEL` | `6` | gzip compression level (0–9); ignored unless compression resolves to `gzip` |
| `STREAMLING__CLICKHOUSE_SINK__BATCH_SIZE` | `100000` | Rows per INSERT for sinks that omit `batch_size`; the per-sink field overrides it |
| `STREAMLING__CLICKHOUSE_SINK__BATCH_FLUSH_INTERVAL` | `1s` | Flush interval for sinks that omit `batch_flush_interval`; the per-sink field overrides it |

## Dynamic Tables

Dynamic tables provide a mechanism for maintaining stateful data structures that can be queried during stream processing. They act as persistent, queryable data stores that can be populated from streaming data and used for lookups, deduplication, and other operations within SQL transforms. Most importantly, these tables can be updated externally by simply changing the underlying datastore (e.g. Postgres) without needing to restart the pipeline.

Optionally, dynamic tables can also be populated by Streamling in runtime by providing a SQL query. At the moment, this SQL query only supports projections and filters. Also, it doesn't have a requirement to return `_gs_op` column. SQL queries defined for dynamic tables are executed as side outputs (see the `Side Outputs` section below) and are guaranteed to be in sync with the main data flow.

### Overview

- **Persistent Storage**: Data persists across pipeline restarts and checkpoints
- **Fast Lookups**: Optimized for checking if values exist in the table
- **Multiple Backends**: Support for in-memory and PostgreSQL.
- **SQL Integration**: Seamless integration with SQL transforms through UDF functions

### Configuration

Dynamic tables are configured in the `transforms` section of the pipeline topology, even though they function as both a data store and a sink. The backend storage is configured at the application level.

Example configuration:

```yaml
transforms:
  # Dynamic table without SQL - acts as a simple key-value store
  user_seen_table:
    type: dynamic_table
    backend_type: postgres # Options: in-memory, postgres
    backend_entity_name: user_tracking_table

  # Dynamic table with SQL - automatically populated from a source
  vip_customers_table:
    type: dynamic_table
    backend_type: Postgres
    backend_entity_name: vip_customers
    sql: |
      SELECT customer_id
      FROM crm.accounts
      WHERE tier = 'vip'
```

### Backend Types

#### In-Memory Backend

- **Use Case**: Development, testing, and low-latency scenarios
- **Persistence**: Data is lost on restart
- **Performance**: Fastest option with lowest latency
- **Configuration**: No additional setup required

```yaml
transforms:
  temp_table:
    type: dynamic_table
    backend_type: InMemory
    backend_entity_name: temp_data
```

#### PostgreSQL Backend

- **Use Case**: Production deployments requiring persistence
- **Persistence**: Data survives restarts and failures
- **Performance**: Good performance with network overhead
- **Configuration**: Requires PostgreSQL connection settings

```yaml
transforms:
  persistent_table:
    type: dynamic_table
    backend_type: Postgres
    backend_entity_name: persistent_data
    # Optional: size of this table's connection pool. Each PostgreSQL dynamic
    # table opens its own pool. When omitted, the global
    # `dynamic_table_backend.postgres.max_connections` applies, then 20. Must be
    # at least 1.
    max_connections: 5
```

Enable the in-memory cache in the application config (or with
`STREAMLING__DYNAMIC_TABLE_BACKEND__POSTGRES__CACHE_ENABLED=true`):

```yaml
dynamic_table_backend:
  postgres:
    cache_enabled: true
```

Then set `time_column` on each backing table whose timestamp advances on every append:

```yaml
transforms:
  persistent_table:
    type: dynamic_table
    backend_type: Postgres
    backend_entity_name: persistent_data
    time_column: updated_at
    # Optional: how long to trust the cache before re-checking table freshness
    # (`SELECT MAX(time_column)`). When omitted (and unset globally), a 1000ms
    # default applies; 0 re-checks on every batch — one database round trip per
    # batch. Raising it trades staleness for round trips: rows written by OTHER
    # writers may be missed for up to this long, while this pipeline's own
    # writes stay visible immediately.
    cache_refresh_debounce_ms: 5000
```

The cache is off by default and is used only when both settings are present. The initial lookup
loads the full table through bounded PostgreSQL cursor pages. Each later `dynamic_table_check`
batch reads `MAX(time_column)` and appends only rows newer than the cached maximum. Streamling
creates an index on the time column for tables it creates; add that index manually only for
pre-existing tables Streamling did not create.

Configs that omit the setting entirely — including ones written before it existed — get the
built-in 1000ms default on upgrade. Set `cache_refresh_debounce_ms: 0` (globally or per
transform) to restore the pre-debounce re-check-on-every-batch behavior.

PostgreSQL dynamic tables are append-only when the in-memory cache is enabled. Updating or deleting
existing membership, including removals, is not supported in this mode. Keeping `time_column` current
is a user requirement and part of the cache's correctness contract. Every process that appends table
membership must use the same serialized-writer protocol:

```sql
BEGIN;
SELECT pg_advisory_xact_lock(hashtextextended('public.persistent_data', 0));
INSERT INTO public.persistent_data (value, updated_at)
VALUES ('new-value', clock_timestamp())
ON CONFLICT (value) DO NOTHING;
COMMIT;
```

Use the schema-qualified table name as the lock key, exactly as shown. Transaction-scoped advisory
locks coordinate only writers that follow this protocol. Each successful append must atomically make
`MAX(time_column)` different by assigning a non-null timestamp strictly newer than the previous
maximum. `NOW()` and `CURRENT_TIMESTAMP` are unsafe here because PostgreSQL fixes them at transaction
start, which can precede waiting for the writer lock; use `clock_timestamp()` after the lock instead.

Streamling takes this lock automatically for its own cached appends and creates new backing tables
with `updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()`. It does not alter existing tables.
Tables created by older Streamling versions with nullable `TIMESTAMPTZ DEFAULT NOW()` need no schema
or data migration: cached Streamling appends explicitly write `clock_timestamp()` after taking the
lock. Future appends from other writers must still follow the protocol above. Cache initialization
checks that the configured column exists and supports `MAX`, but it cannot verify that other writers
obey the protocol. If that cannot be guaranteed, leave caching disabled; uncached tables continue to
use batched PostgreSQL lookups.

### Usage with SQL Transforms

Dynamic tables are accessed within SQL transforms using the `dynamic_table_check` UDF (User Defined Function). This function checks if a value exists in the specified dynamic table.

#### Example: Deduplication

```yaml
transforms:
  # First, define a dynamic table
  seen_users:
    type: dynamic_table
    backend_type: Postgres
    backend_entity_name: user_dedup
    sql: |
      SELECT user_id
      FROM user.events

  # Then use it in a SQL transform
  filtered_events:
    type: sql
    sql: |
      SELECT *
      FROM user.events
      WHERE NOT dynamic_table_check('seen_users', user_id)
    primary_key: event_id
```

#### Example: Lookup filter

```yaml
transforms:
  vip_customers:
    type: dynamic_table
    backend_type: Postgres
    backend_entity_name: vip_customers
    sql: |
      SELECT customer_id
      FROM crm.accounts
      WHERE tier = 'vip'
  vip_orders:
    type: sql
    sql: |
      SELECT id, customer_id, amount, created_at
      FROM orders.events
      WHERE dynamic_table_check('vip_customers', customer_id)
    primary_key: id
```

#### UDF Function Signature

The `dynamic_table_check` function has the following signature:

- **Parameters**:
  - `table_name` (string): Name of the dynamic table to query
  - `value` (string **or** `text[]`): Value(s) to check for existence
- **Returns**: `boolean` - `true` if the value exists in the table, `false` otherwise

`value` accepts two forms:

- **Scalar `text`** — returns `true` iff the single value is present in the table.
- **Array `text[]`** (`List` or `LargeList` of `text`) — **any-match**: returns `true` iff **any** element of the array is present in the table. Null handling is explicit: a **null array yields null**, an **empty array yields `false`**, and **null elements are skipped**. Distinct values are deduplicated per batch before the lookup. Nested arrays (`text[][]`) are not supported — dynamic tables are a flat set of strings.

```sql
-- any element of the array present in the table?
SELECT * FROM src WHERE dynamic_table_check('tracked_wallets', accounts)
```

### Source Validation

Dynamic tables include built-in validation to ensure data consistency. When a dynamic table with SQL is used in a SQL transform,
**both must reference the same input**. This prevents issues where the dynamic table and the transform are out of sync.
This input can be a source or another transform.

### Performance Considerations

- **Batch Operations**: The UDF processes batches of values
- **Backend Choice**: Choose backends based on your latency and persistence requirements
- **Indexing**: PostgreSQL backend automatically creates an index for optimal lookup performance

## Tables

A `table` transform keeps the latest row per primary key, built from a stateless SQL query. Other nodes read the table's SQL output by name, and [lookups](#lookups) read its rows.

```yaml
transforms:
  tokens:
    type: table
    backend_type: in_memory # required: in_memory, or a table backend's id from a plugin library
    primary_key: address # required; comma-separated for composite keys
    window: block_time >= watermark(block_time) - interval '1 hour' # optional
    lookup_versions: journal # optional: journal (default) or latest
    journal_trim: on_finalize # optional: on_finalize (default) or never
    sql: SELECT address, symbol, decimals, block_time FROM token_events WHERE chain = 'eth'

sinks:
  tokens_pg:
    type: postgres
    from: tokens # reads the table's SQL output
    table: tokens
    on_conflict: update
    schema: public
    primary_key: address
```

| Field          | Notes                                                                                                         |
| -------------- | ------------------------------------------------------------------------------------------------------------- |
| `backend_type` | Required. `in_memory`, or the id of a table backend a plugin library provides. See [Backends](#backends). |
| `primary_key`  | Required. Key columns must be in the SQL output. A null key value fails the pipeline.                         |
| `window`       | Optional. A SQL predicate; the table keeps only the rows it is true for. See [Windows](#windows). |
| `lookup_versions` | Default `journal`: a lookup reads the table as of its batch (see [Lookups](#lookups)). `latest`: every lookup reads the latest rows. |
| `journal_trim` | Default `on_finalize`: the earlier versions lookups read are dropped once a checkpoint finalizes. `never` keeps every version; on `in_memory` the table's memory grows without bound, and startup logs a warning. |
| `on_schema_change` | Default `fail`. What happens when a backend kept the table across a restart and the table's columns or primary key changed: `fail` stops startup, `reset` drops the stored table and its aggregates, logs a warning and starts empty. `in_memory` ignores it, and a durable backend accepts only `fail`; see [Table recovery](#table-recovery). |
| `sql` | Required. Use projections and filters over one source or transform. |
| `reduce_list` | Optional. Reduce a complete list of structs with a grouped query over `items` before storing the parent row. |
| `telemetry` | Optional. Standard rules apply. |

The table is applied inside the node its SQL reads, before that node hands the batch to anyone else. On a source with a `filter`, the table gets only the rows the filter keeps.

Each partition of that node applies its own batches. Keep all versions of a key in one partition (for Kafka, key the topic by the table's primary key); otherwise the table keeps whichever version is applied last.

### Applying and reading

Each row of the SQL output is applied by primary key, in order. A row whose `_gs_op` is `i`, `c`, `r` or `u` replaces the key's row, or inserts it. A `d` removes the key's row, if there is one. Matching is case-insensitive. Any other `_gs_op` value fails the pipeline.

A row that the table's `WHERE`, or its source's `filter`, drops is not applied: the key keeps the row it had. So with `WHERE balance > 0`, an update of a balance to 0 leaves the old balance in the table and in its aggregates. Filter in the table only on values that never change for a key, and put a condition on a value that can change in the `WHERE` of the [`table_agg`](#aggregates), which always sees the key's latest row.

`FROM tokens` in a SQL transform, or `from: tokens` on a sink, handler, script or plugin, reads the table's SQL output unchanged, `_gs_op` included. The SQL runs once per batch, so these are the rows that were applied to the table, also when it calls `random()` or a lookup. Joins against a table are not supported yet; use [lookups](#lookups) for primary-key lookups. A table with no readers is still maintained and still takes part in checkpointing.

### Lookups

Three functions read the row in `table` whose primary key `key` equals the values:

| Function | Returns |
| --- | --- |
| `lookup_eq(table, key, value_1, ..., value_n, column)` | `column` of the row, or `NULL` if no row matches. |
| `lookup_row(table, key, value_1, ..., value_n)` | A struct of the row's columns, or `NULL` if no row matches. Read a field with `lookup_row(...)['amount']`. |
| `lookup_exists(table, key, value_1, ..., value_n)` | `true` if a row matches, otherwise `false`. Never `NULL`. |

```yaml
transforms:
  rates_mapping:
    type: table
    backend_type: in_memory
    primary_key: address
    sql: SELECT address, amount FROM rates
  enriched:
    type: sql
    primary_key: id
    sql: SELECT *, lookup_eq('rates_mapping', 'address', address, 'amount') AS calc_amount FROM transactions
  balances:
    type: table
    backend_type: in_memory
    primary_key: address,token
    sql: SELECT address, token, amount, updated_at FROM balance_events
  payments_enriched:
    type: sql
    primary_key: id
    sql: >-
      SELECT *,
        lookup_row('balances', 'address,token', sender, token) AS sender_balance,
        lookup_exists('balances', 'address,token', receiver, token) AS receiver_holds_token
      FROM payments
```

- `table`, `key` and `column` are string literals. `key` is the table's whole primary key, comma-separated as in its `primary_key`, and one value follows per key column, in that order. Invalid calls fail at startup.
- Each value is cast to its key column's type. A `NULL` value, or one that cannot be cast, in any position is a miss: `NULL`, or `false` from `lookup_exists`.
- `lookup_row`'s struct holds every column `lookup_eq` can read, with the table's column types. A `lookup_row` call probes the table once for all of them, where each `lookup_eq` call probes it again.
- A lookup from a node downstream of the table's input, such as a SQL transform reading the same source (a self-join), reads the table as it was when the input applied the batch being processed: every row up to and including that batch, and nothing later, however far the input has run ahead of its readers. With several input partitions, that moment includes what the other partitions had applied by then. Every key, and every [`table_agg`](#aggregates) over the table, is read at that same moment. This holds for any number of readers. Its limits:
  - Within a batch, a row also sees the rows after it in the same batch.
  - With several input partitions, what the other partitions had applied depends on how their applies interleave, so results can differ between runs.
  - A script, handler or plugin transform with a `batch_size` or `batch_flush_interval` merges batches. A lookup that reads batches it merged after the table's input applied them reads the table as of the last batch merged, so a row also sees the batches merged after its own, up to that transform's `batch_size` rows or `batch_flush_interval`, whichever comes first.
- Lookups from other inputs read the table's latest state, not synchronized with it: a row processed before its key reaches the table gets `NULL`. This includes rows processed right after startup, and a node that reads the same source as the table's input without reading through it. For example, when the table reads transform `clean`, a transform reading `clean`'s source directly isn't synchronized.
- With `lookup_versions: latest`, every lookup reads the latest rows instead, like a lookup from another input.
- The table keeps the earlier versions of rows that changed, and the dropped chunks they live in, for a checkpoint interval plus the time to finalize the checkpoint (with `journal_trim: never`, for good). A checkpoint that doesn't finalize, such as one stuck on a slow sink, holds them until the next one does. The final checkpoint starts once all sources have ended, not when the first one does; the versions of later changes are kept until the pipeline stops. `table_versions` and `table_retired_bytes` show what's held.
- After a restart, a table on a durable backend holds its last committed rows. An `in_memory` table starts empty, so a lookup of a key that hasn't been written since the last checkpoint returns `NULL` until the key is written again.

### Windows

`window` is a boolean SQL expression over the table's columns. Rows it is `false` or `NULL` for are garbage collected:

```yaml
window: block_time >= watermark(block_time) - interval '1 hour'
```

- Columns must be in the table's SQL output. `_gs_op` is not stored, so it can't be used.
- `watermark(column)` is the largest value of `column` the table has stored, so the window follows the data's own time. Use it whenever the data has an event-time column. See [Event time](#event-time-watermark).
- `now()` is wall-clock time, evaluated on each GC pass. When replaying data older than the window, such as with `starting_offsets: earliest`, rows are evicted as soon as a GC pass runs, so lookups during the replay miss them. `watermark()` doesn't have this problem.
- `__timestamp` is the wall-clock time the row was applied to the table, for when the data has no event-time column: `window: __timestamp >= now() - interval '1 hour'`. An upsert refreshes it. The SQL output cannot contain a `__timestamp` column. During a replay every row is fresh, so the table holds everything applied in the last hour.
- `__timestamp` can't be read by lookups, and isn't in `lookup_row`'s struct.
- GC passes run as the table's input delivers batches:
  - with `watermark()`, inside every apply that stores rows, so a batch's rows are evicted as soon as they're outside the window;
  - for any window, at the end of an apply, at most once per `table.window_gc_interval` in the app config (default `1s`, override with `STREAMLING__TABLE__WINDOW_GC_INTERVAL`). An idle input still delivers empty batches, at least one per checkpoint, so collection doesn't wait for new data. Until a row is collected, a lookup can still return it.
- A window that compares a column, or a `CAST` of one, with an expression of `now()` or `watermark()` is a range: a GC pass evicts the rows below the bound, and skips stored batches wholly inside the window by the min, max and null count each keeps of that column:
  - `block_time >= watermark(block_time) - interval '1 hour'` for a timestamp column
  - `block_timestamp >= watermark(block_timestamp) - 3600` for integer epoch seconds
  - `block_time >= now() - interval '1 hour'`
  - `block_timestamp >= extract(epoch from now() - interval '1 hour')`

  Any other window, such as a function of the column (`to_timestamp(block_timestamp) >= now() - interval '1 hour'`) or several comparisons, still works, but every pass evaluates every stored row; startup logs a warning. Skipping pays off when rows arrive roughly in time order.
- Eviction only changes the table's storage. The table's SQL output, which other nodes read, doesn't emit anything for evicted rows.

#### Event time (`watermark`)

`watermark(column)` takes one column of the table. It starts `NULL` and rises to the largest non-null value of the column in every row the table stores, upserts and deletes alike. It never goes down: deleting, updating or evicting the row that set it doesn't lower it.

With `window: block_time >= watermark(block_time) - interval '1 hour'`, applying in order:

| Apply | Watermark | Effect |
| --- | --- | --- |
| A@10:00, B@10:20 | 10:20 | Both kept. |
| C@11:10 | 11:10 | A is evicted: it's before 10:10. |
| late D@09:30 | 11:10 | D is stored and evicted in the same apply. No lookup sees it. |
| B updated to @10:05 | 11:10 | B's old row is replaced, and the new one is outside the window, so B is gone. |
| C deleted | 11:10 | The watermark stays. |
| input idle for 3 hours | 11:10 | Nothing is evicted. |
| restart | 11:10, or `NULL` | A durable backend restores the committed watermark. On `in_memory` the replay rebuilds it. |

- A lookup sees the window as it was at its own batch. Rows evicted by that batch or earlier ones are gone; rows evicted by later batches are still visible.
- During a replay, the table holds the window that ends at the latest stored time, and a lookup reads the table [as of its own batch](#lookups). So lookups and [aggregates](#aggregates) give the results they gave live, within the limits there: rows later in the same batch, and how other partitions interleave.
- All partitions of the table's input share one watermark. A partition behind the others has its rows older than the window evicted as they arrive.
- An out-of-order allowance is a larger interval: `watermark(block_time) - interval '1 hour 5 minutes'`.
- One timestamp far in the future moves the watermark there for good and evicts everything else. Cap it with the wall clock: `block_time >= least(watermark(block_time), now()) - interval '1 hour'`.
- `watermark()` can only be used in a `window`.

### Backends

A backend stores the table and its aggregates. It decides what stays in memory, what it evicts, and whether the table survives a restart.

`in_memory` is built in. It keeps every row in memory and nothing on disk. After a restart the table starts empty and its source replays from the last committed offsets, so keys written before the last checkpoint are missing until they are written again. It has one setting, `max_dead_ratio`, default `0.25`: storage stays within about (1 + `max_dead_ratio`) × the live rows. Each batch cleans up to (1 + 1/`max_dead_ratio`) stored rows per written row, at least 1024. Lower values use less memory and more CPU.

Other backends come from plugin libraries (see [Table Backends](#table-backends) under the plugin system). `backend_type` takes the backend's id. The settings of a backend go in the app config, not the pipeline, so credentials stay out of pipelines:

```yaml
# config.yaml
table:
  backends:
    in_memory:
      max_dead_ratio: "0.1"
    my_backend:
      host: localhost
      port: "5432"
```

Each setting reaches the backend as a string, and env vars override them: `STREAMLING__TABLE__BACKENDS__MY_BACKEND__PASSWORD`. All tables on a backend share its settings, and whatever limits it applies, such as a memory budget. The backend's documentation lists them. A `backend_type` that no loaded plugin provides fails startup, listing the backends that are loaded.

A pipeline can mix `in_memory` tables with tables on one plugin backend. Two different plugin backends in one pipeline are rejected.

### Table recovery

A durable backend commits its tables together with the pipeline's checkpoints and the positions of the sources:

1. A source notes its position, then sends a checkpoint's marker right after the rows that the position covers. A table waits until the marker has arrived on every live partition of its input, then has the backend prepare its changes, which are exactly those of these rows.
2. Once every table and sink has acknowledged the checkpoint, the backend commits the changes of all its tables and the positions of all sources at once.
3. Only then is the checkpoint finalized, which is when sources save their positions to the state backend, and Kafka sources commit their offsets, as in any other pipeline.

A checkpoint that every table prepared doesn't time out, however long a sink takes to acknowledge it, and the next one starts only after it commits. `checkpoint_timeout_sec` applies while a table still waits for the marker.

After a restart the tables hold their last committed rows and every source reads on from the position committed with them, whatever the state backend or the broker says. So the tables take every row once, and the rows sent after a restart have values that a run without one could have sent. Rows sent after the last commit are sent again: sinks see them at least once, and so do external side effects. The exception is a source that follows a chain: if blocks sent after the last commit are reorged while the pipeline is down, the source reads the new blocks and doesn't know of the old ones, so their rows stay in the sinks. The tables aren't affected. A `confirmation_depth`, on sources that have it, makes this less likely. A failed commit stops the pipeline without finalizing the checkpoint. A backend can ask for a checkpoint before the next interval, for example to free memory.

When a source ends, the next checkpoint commits its last rows, and the checkpoints go on while another source reads. When all have ended, one last checkpoint commits the remaining rows. So does a shutdown if `drain_policy` has the pipeline drain, and every source stops where it can read on. A ClickHouse source inside a page can't: the tables then stay at the last committed checkpoint, a warning names the source, and a restart replays the rows after it. The process exits cleanly either way.

At startup:

- A source that feeds a table and has no position in the tables' checkpoint is an error. A source that only feeds sinks starts from the state backend then, or where it is configured to.
- If the tables have no checkpoint yet, sources start from the state backend. A warning says if one that feeds a table has a position there: the tables were lost or replaced, and miss all rows before it. Use a new application ID to read them.
- A plugin source takes part if it [reports its position](#source-positions). For one that doesn't, a crash between the commit and the save of its position applies the rows of that checkpoint to the tables again, so totals can come out too high. A warning names each such source that feeds a table.

With a table on a durable backend, Kafka sources assign themselves their partitions instead of joining the consumer group, so run one process per application ID. A partition added to a topic is read from its first row, within 5 minutes or after a restart.

A topic must keep its rows until a checkpoint has committed them. If it deletes rows that a Kafka source still has to read, the pipeline fails, at startup or while it runs, and names the topic, the partition and both offsets: going on would lose these rows for good. Set the topic's retention well above the longest time the pipeline can be down or behind. To go on, use a new application ID, which replays what the topic still has. Without a table on a durable backend, the source goes on where `starting_offsets` says.

A pipeline with a table on a durable backend is also checked at startup:

- Transforms must be `sql`, `table`, `table_agg`, or a plugin that declares that it [keeps no state](#source-positions).
- Sinks must be `blackhole`, or `postgres` with `on_conflict: update` and a primary key, so replayed rows overwrite themselves.
- `on_schema_change: reset` is rejected.
- What decides the content of the stored rows must be the same as when they were stored. The error names what changed; undo it, or use a new application ID and replay the input. See below.

The backend saves the pipeline's definition with the rows, and compares it on a restart. The definition holds, for the tables on the backend and every node their rows come from, by a `FROM` or a lookup:

| Node | Compared |
| --- | --- |
| `table` | `backend_type`, `primary_key`, `sql`, `window`, `reduce_list` |
| `table_agg` on such a table | `sql` |
| `sql` | `primary_key`, `sql`, `preserve_identifier_case` |
| `kafka` source | `topic`, `starting_offsets`, `include_metadata`, `filter`, `primary_key`, `data_format`, `schema` |
| `clickhouse` source | `table_name`, `filter`, `start_at`, `columns`, `primary_key` |
| `hybrid` source | The same of both phases, `offset_table`, `primary_key` |
| `file` source | `path`, `format`, `primary_key`, and whether `mode` is `bounded` |
| Plugin source, plugin transform | `type`, `from`, `primary_key`, and every option except those below |

- Names of nodes count, since positions and tables are saved under them. The layout of SQL, comments, and the case of keywords and unquoted names don't.
- Everything else can change between runs: sinks, other branches of the pipeline, parallelism, batching, telemetry, the `kafka` options that get past an unreadable schema, the settings of the table backends, and a table's `lookup_versions` and `journal_trim`.
- A plugin's option is left out if its name, before a unit such as `_ms` or `_secs`, ends in `batch_size`, `page_size`, `buffer_size`, `buffered_items`, `blocks_per_batch`, `concurrency`, `parallelism`, `timeout`, `retries`, `backoff`, or `poll_`, `polling_`, `flush_` or `batch_interval`; or if it ends in `password`, `passwd`, `secret`, `secrets`, `credentials`, `api_key`, `access_key`, `access_key_id`, `secret_key`, `private_key`, `api_token`, `auth_token` or `access_token`. Any other option counts. An `http`, `https`, `ws` or `wss` URL, or a list of them with commas, counts by its scheme, host (with the port) and the path segments shorter than 16 characters: `http://erpc/main/evm/1` and `http://erpc/main/evm/8453` are two chains. Longer segments, the query and the user info are left out, since they can hold a key that is rotated. So a change there is not noticed, even if it selects another chain, as `?network=` does. The URL of an object store counts with its path. The value is saved as a hash unless it is a number or a boolean, since it could hold a credential.

`in_memory` tables take no part in this, and pipelines without a durable backend have none of these restrictions.

A source must send markers on every live partition, idle ones included, and must save its position only on finalization. A plugin source must save the position it had when `process_checkpoint_marker` was called for that checkpoint, which covers the batches that `generate_batch` returned until then and no others. One built with `streamling-plugin` 0.2.5 or older has to be rebuilt: its marker lets the next batch into the checkpoint. Where its position is stored is configured separately (see `state`), and must survive a restart too.

### Aggregates

A `table_agg` transform keeps `SELECT <key>, <aggregates> FROM <table> GROUP BY <key>` over a table's rows, updated as the table changes. [Lookups](#lookups) read it by the GROUP BY key. Over a [windowed](#windows) table it's a sliding aggregate: a row stops counting when the window evicts it.

```yaml
transforms:
  hour_window:
    type: table
    backend_type: in_memory
    primary_key: tx_hash
    window: block_time >= watermark(block_time) - interval '1 hour'
    sql: SELECT tx_hash, address, amount, block_time FROM transfers
  hour_volumes:
    type: table_agg
    sql: SELECT address, sum(amount) AS hour_volume, count(*) AS transfers FROM hour_window GROUP BY address
  enriched:
    type: sql
    primary_key: id
    sql: SELECT *, lookup_eq('hour_volumes', 'address', sender, 'hour_volume') AS sender_hour_volume FROM transactions
```

| Field       | Notes                                 |
| ----------- | ------------------------------------- |
| `sql`       | Required. See below.                  |
| `telemetry` | Optional. Standard rules.             |

The SQL is `SELECT <key>, <select expressions> FROM <table> [WHERE ...] GROUP BY <key>`:

- `FROM` names one `table`.
- There is exactly one GROUP BY expression, and the SQL selects it. That column is the key lookups use. For a composite key, group by a concatenation: `SELECT address || ':' || token AS key, ... GROUP BY 1`.
- The aggregates are `count(*)`, `count(expr)`, `sum(expr)` and `avg(expr)`, without `DISTINCT`, `FILTER` or `ORDER BY`. Select expressions can combine them: `sum(amount) / count(*) AS mean`.
- `WHERE` filters the table's rows before they are grouped. A row that an update makes it reject leaves its group, unlike in the `WHERE` of the [table](#applying-and-reading).
- Every function must be deterministic, so `now()`, `random()` and lookups are rejected.
- `_gs_op` can't be read: tables don't store it.
- `HAVING`, joins, subqueries, `ORDER BY`, `LIMIT` and window functions are rejected.

How it's maintained:

- The aggregate always equals its SQL run over the table's current rows. An upsert retracts the key's previous row and adds the new one. A delete or a window eviction retracts the row.
- A group exists while it has rows, including rows whose aggregate arguments are `NULL`. Once its last row goes, lookups return `NULL`.
- Rows with a `NULL` key aren't aggregated.
- It's updated inside the table's apply, so a lookup has the same guarantees as a lookup on the table, and reads the aggregate at the same moment as a lookup on the table from the same batch: the aggregate equals its SQL over the table's rows at that moment, whichever partitions they came from. Evictions follow the table's GC passes: an expired row counts until a pass evicts it.
- Retracting floating-point values accumulates rounding error, and a sum or average that saw a NaN or an infinity stays NaN after that row is gone, until the group is empty. Integers and decimals, `decimal_arb` included, are exact.
- Only lookups read a `table_agg`. Naming it in `FROM` or `from:` is rejected.
- It shares its table's backend, so after a restart both resume from the same checkpoint, or on `in_memory` both start empty.

## Side Outputs

Side outputs allow emitting data to a "side" processor without modifying the main data flow. They're not part of the topology definition
(not visible in the LogicalPlan). The implementation can slightly differ between operators, but the general idea is that side outputs are executed
right before the data is emitted (by receiving a `RecordBatch`).

Side outputs populate dynamic tables (when a SQL query is defined) and tables. On a source with a `filter`, side outputs see every row the source reads, except a table's, which sees only the rows the filter keeps. A source with a table or a dynamic table reads all of its columns, not only the ones its readers select.

## Checkpointing

Each Streamling instance checkpoints independently. In the [payment example](../README.md#how-it-works),
the Kafka source commits offsets only after ClickHouse and the Slack webhook have both confirmed their writes.

```mermaid
flowchart LR
    accTitle: Checkpoints and recovery
    accDescr: The source commits offsets after both sinks acknowledge the checkpoint. A restart before that commit replays events from the previous checkpoint.
    M["Source marks<br/>Kafka offsets"] --> W["Sinks flush<br/>pending writes"]
    W -->|Both confirm| C["Commit offsets"]
    W -.->|Restart before commit| R["Replay from the<br/>last checkpoint"]
```

This gives **at-least-once delivery**. If a sink writes a record and Streamling stops before the source commits,
the sink can receive that record again. Use a stable event ID to deduplicate alerts or [upsert rows](#postgres-sink).

The [checkpoint protocol](rfcs/0001-checkpointing.md) assigns each checkpoint a sequential number called an epoch.

1. The coordinator sends a marker to each source. Sources record their positions and pass the marker downstream with the data.
2. Transforms forward the marker even if they filter out every row.
3. Each sink flushes pending writes through the marker, then acknowledges the epoch.
4. After all acknowledgements arrive, the coordinator sends a finalizer. Sources commit the recorded positions and forward the finalizer downstream.

A source that ends, such as a `bounded` file source, waits for the next checkpoint, which covers its last rows. Later checkpoints leave it out and go on for the other sources, and a restart doesn't read it again. When the last source ends, a final checkpoint follows at once.

In this Kafka → SQL → Print example, the source commits offsets for epoch 1. It skips the commit for epoch 2 because the offsets haven't changed.

```
2025-12-03T18:10:20.399911Z  INFO tokio-runtime-worker ThreadId(03) streamling_core::checkpoints::checkpoint_management: Sending checkpoint with epoch: 1
2025-12-03T18:10:20.400262Z DEBUG tokio-runtime-worker ThreadId(07) streamling_connectors::table_providers::kafka: Received epoch marker: CheckpointEpoch(1)
2025-12-03T18:10:20.400465Z DEBUG tokio-runtime-worker ThreadId(07) streamling_connectors::table_providers::kafka: Current position: TPL {app.events.account/0: offset=Offset(87) metadata="", error=Ok(()); app.events.account/1: offset=Offset(19) metadata="", error=Ok(()); app.events.account/2: offset=Offset(241) metadata="", error=Ok(()); app.events.account/3: offset=Offset(2) metadata="", error=Ok(())}
2025-12-03T18:10:20.508865Z DEBUG tokio-runtime-worker ThreadId(11) streamling_core::checkpoints::checkpoint_management: [CheckpointCoordinator] Received checkpoint ACK for epoch: 1 from sink
2025-12-03T18:10:20.508998Z  INFO tokio-runtime-worker ThreadId(11) streamling_core::checkpoints::checkpoint_management: Epoch finalized: 1
2025-12-03T18:10:20.613465Z DEBUG tokio-runtime-worker ThreadId(11) streamling_connectors::table_providers::kafka: Received epoch finalizer: CheckpointEpoch(1)
2025-12-03T18:10:20.613503Z DEBUG tokio-runtime-worker ThreadId(11) streamling_connectors::table_providers::kafka: Committing position: TPL {app.events.account/0: offset=Offset(87) metadata="", error=Ok(()); app.events.account/1: offset=Offset(19) metadata="", error=Ok(()); app.events.account/2: offset=Offset(241) metadata="", error=Ok(()); app.events.account/3: offset=Offset(2) metadata="", error=Ok(())}
2025-12-03T18:10:20.620278Z DEBUG tokio-runtime-worker ThreadId(11) streamling_connectors::table_providers::kafka: Saving position to state backend: TopicPartition { topic: "app.events.account", partition: 0, offset: TopicPartitionOffset { offset: 87, updated_at: 1764785420620 } }
2025-12-03T18:10:20.620308Z DEBUG tokio-runtime-worker ThreadId(11) streamling_connectors::table_providers::kafka: Saving position to state backend: TopicPartition { topic: "app.events.account", partition: 1, offset: TopicPartitionOffset { offset: 19, updated_at: 1764785420620 } }
2025-12-03T18:10:20.620317Z DEBUG tokio-runtime-worker ThreadId(11) streamling_connectors::table_providers::kafka: Saving position to state backend: TopicPartition { topic: "app.events.account", partition: 2, offset: TopicPartitionOffset { offset: 241, updated_at: 1764785420620 } }
2025-12-03T18:10:20.620326Z DEBUG tokio-runtime-worker ThreadId(11) streamling_connectors::table_providers::kafka: Saving position to state backend: TopicPartition { topic: "app.events.account", partition: 3, offset: TopicPartitionOffset { offset: 2, updated_at: 1764785420620 } }
2025-12-03T18:10:21.466247Z  INFO tokio-runtime-worker ThreadId(03) streamling_core::checkpoints::checkpoint_management: Sending checkpoint with epoch: 2
2025-12-03T18:10:21.573524Z DEBUG tokio-runtime-worker ThreadId(05) streamling_connectors::table_providers::kafka: Received epoch marker: CheckpointEpoch(2)
2025-12-03T18:10:21.573603Z DEBUG tokio-runtime-worker ThreadId(05) streamling_connectors::table_providers::kafka: Current position: TPL {app.events.account/0: offset=Offset(87) metadata="", error=Ok(()); app.events.account/1: offset=Offset(19) metadata="", error=Ok(()); app.events.account/2: offset=Offset(241) metadata="", error=Ok(()); app.events.account/3: offset=Offset(2) metadata="", error=Ok(())}
2025-12-03T18:10:21.681840Z DEBUG tokio-runtime-worker ThreadId(03) streamling_core::checkpoints::checkpoint_management: [CheckpointCoordinator] Received checkpoint ACK for epoch: 2 from sink
2025-12-03T18:10:21.681873Z  INFO tokio-runtime-worker ThreadId(03) streamling_core::checkpoints::checkpoint_management: Epoch finalized: 2
2025-12-03T18:10:21.787167Z DEBUG tokio-runtime-worker ThreadId(03) streamling_connectors::table_providers::kafka: Received epoch finalizer: CheckpointEpoch(2)
2025-12-03T18:10:21.787226Z DEBUG tokio-runtime-worker ThreadId(03) streamling_connectors::table_providers::kafka: Current position already committed, so skipping commit
```

## State Backends

Streamling supports multiple state backend implementations for persisting operator state.

`application_id` (`STREAMLING__APPLICATION_ID`) selects the state namespace. Use the same ID for replicas of
one pipeline and distinct IDs for unrelated pipelines sharing a backend. The CLI default is `local_app_v1`.

### In-Memory State Backend

- Simple HashMap-based implementation
- Suited for testing and local development
- No persistence between restarts
- Lowest latency but no durability guarantees

### SQLite State Backend

- Uses SQLite for state storage
- Good for single-node deployments or local development
- Persists data to a local file
- The engine and each plugin library take turns at the file, through a lock file beside it (`state.db-lock`). They
  corrupt it otherwise, so rebuild plugins that were built with an SDK from before the lock file existed
- Schema:
  ```sql
  CREATE TABLE state (
    namespace TEXT,
    key TEXT,
    data TEXT NOT NULL,
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY(namespace, key)
  );
  ```
- Sqlite database file is created automatically on startup if it doesn't exist.
- The `created_at` field is automatically set to the current timestamp when new state records are created and preserved on updates.

### PostgreSQL State Backend

- Uses PostgreSQL for state storage
- Recommended for production deployments
- Supports high availability
- Schema:
  ```sql
  CREATE TABLE streamling.state (
    namespace TEXT,
    key TEXT,
    data JSONB NOT NULL,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY(namespace, key)
  );
  ```
- Postgres schema and table are created automatically on startup if they don't exist.
- The `created_at` field is automatically set to the current timestamp when new state records are created and preserved on updates.

You can choose a state backend by setting the `STREAMLING__STATE_BACKEND__BACKEND_TYPE` environment variable to one of the following values:

- `InMemory` (used by the quick start)
- `Postgres`
- `Sqlite` (CLI default, local file `./state.db`)

### Usage with Kafka Source Checkpoints

When a checkpoint is finalized, the Kafka source saves the offset and update time under
`{reference_name}:{topic}:{partition}` in the pipeline's state namespace. It also commits offsets to Kafka.

At startup, the source seeks each assigned partition to its saved Streamling offset. If the state is missing,
even when Kafka has a committed offset, the source uses `starting_offsets` for that partition.

- `earliest` (default) starts at the oldest retained record and can replay records already processed.
- `latest` starts at the end of the partition and can skip unread records.

This also applies when a replacement replica starts with an empty local database. For [multiple replicas](#scaling-a-kafka-source),
share the durable backend and namespace so the new owner can read the previous owner's checkpoint.

## Error Handling

Streamling uses `StreamlingError`, a custom error type that wraps `anyhow::Error` and integrates with DataFusion while providing rich error context and semantic flags.

### Why Context Matters

Errors are messages meant for humans (debugging) or machines (automated recovery). Without context, errors become useless for both. Consider a common antipattern where we catch errors and throw them up the stack as fast as possible:

```rust
// Bad: error forwarding strips away meaning
fn process_batch(&self) -> Result<RecordBatch> {
    let data = self.fetch_data()?;      // "connection refused"
    let parsed = parse_avro(data)?;      // just forwards the error
    Ok(transform(parsed)?)
}
```

When this fails in production, you get `"connection refused"`. But connection to _what_? During _which operation_? In _which pipeline_? The error shows where it originated but not the logical path through the application—the path you actually need to debug the issue.

Backtraces don't solve this either. In async Rust, they're dominated by noise (dozens of `GenFuture::poll()` frames) and still only show _origin_, not _intent_.

**Context captures intent.** Each `.context()` call answers: "What was I trying to do when this failed?"

```rust
// Good: context captures the logical path
fn process_batch(&self) -> Result<RecordBatch> {
    let data = self.fetch_data()
        .streamling_context("failed to fetch data from schema registry")?;
    let parsed = parse_avro(data)
        .streamling_context("failed to parse Avro payload")?;
    transform(parsed)
        .streamling_context("failed to transform batch")
}
```

Now the error reads: `"failed to transform batch: failed to parse Avro payload: invalid schema version"`. You know exactly what the code was trying to do at each level.

For more on this philosophy, see [Stop Forwarding Errors, Start Designing Them](https://fast.github.io/blog/stop-forwarding-errors-start-designing-them/).

### StreamlingError

`StreamlingError` is the standard error type with two semantic flags:

- **`internal`**: Internal errors are not likely to be caused by user input and may contain implementation details. User-facing errors (e.g., invalid configuration) should have this flag unset.
- **`retriable`**: Indicates the operation can be retried (e.g., transient network errors like connection refused or timeout).

These flags enable automated error handling (retry logic) and safe error display to end users.

### Creating Errors

#### Macros (preferred for simple cases)

```rust
use streamling_core::{streamling_err, streamling_bail, streamling_user_err, streamling_user_bail, streamling_retriable_err};

// Internal, non-retriable error
let err = streamling_err!("failed to process item {}", item_id);

// Early return with internal, non-retriable error
if value < 0 {
    streamling_bail!("value must be non-negative, got {}", value);
}

// User-facing, non-retriable error (safe to show to users)
let err = streamling_user_err!("invalid configuration: {}", reason);

// Early return with user-facing error
if input.is_empty() {
    streamling_user_bail!("input cannot be empty");
}

// Internal, retriable error (for transient failures)
let err = streamling_retriable_err!("connection to {} timed out", host);
```

#### Constructors (for more control)

```rust
use streamling_core::error::StreamlingError;

// Basic constructors
let err = StreamlingError::new("internal error");           // internal, non-retriable
let err = StreamlingError::user("user-facing error");       // user-facing, non-retriable
let err = StreamlingError::retriable("transient failure");  // internal, retriable

// With cause (wraps another error)
let err = StreamlingError::with_cause("write failed", io_error);           // internal, non-retriable
let err = StreamlingError::user_with_cause("config error", parse_error);   // user-facing, non-retriable
let err = StreamlingError::retriable_with_cause("connection failed", e);   // internal, retriable
```

#### Chainable Modifiers

Errors can be modified after creation:

```rust
let err = StreamlingError::new("error")
    .mark_retriable()      // mark as retriable
    .mark_user_facing()    // mark as user-facing (not internal)
    .context("additional context");  // add context, preserves flags
```

### Adding Context

Use the `ResultExt` trait to add context to any `Result`:

```rust
use streamling_core::error::ResultExt;

fn process() -> Result<()> {
    // Eager context (always evaluated)
    some_operation()
        .streamling_context("failed to perform operation")?;

    // Lazy context (only evaluated on error)
    expensive_operation()
        .streamling_with_context(|| format!("failed for item {}", compute_id()))?;

    Ok(())
}
```

When applied to `Result<T, StreamlingError>`, the `internal` and `retriable` flags are preserved. For other error types, creates an internal, non-retriable error.

### Automatic Conversions

`StreamlingError` provides `From` implementations for common error types:

| Source Type                | `internal` | `retriable`             |
| -------------------------- | ---------- | ----------------------- |
| `anyhow::Error`            | `true`     | `false`                 |
| `arrow_schema::ArrowError` | `true`     | `false`                 |
| `DataFusionError`          | `true`     | `false`                 |
| `std::io::Error`           | `true`     | Depends on error kind\* |

\*I/O errors are marked retriable for: `ConnectionRefused`, `ConnectionReset`, `ConnectionAborted`, `NotConnected`, `TimedOut`, `Interrupted`.

`StreamlingError` also converts to `DataFusionError` automatically, enabling seamless use with the `?` operator at trait boundaries.

### Checking Error Properties

```rust
if err.is_retriable() {
    // Implement retry logic
}

if !err.is_internal() {
    // Safe to display to user
    show_to_user(&err.to_string());
}
```

### DataFusion Integration

DataFusion traits require `datafusion::error::Result<T>`. Use `StreamlingError` or the `IntoStreamlingResult` trait:

```rust
use streamling_core::error::{Result, ResultExt, IntoStreamlingResult};

impl TableProvider for MyProvider {
    async fn scan(&self, ...) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        // StreamlingError converts to DataFusionError automatically
        let schema = fetch_schema(&self.url)
            .streamling_context("failed to fetch schema")?;

        // Or convert anyhow::Result explicitly
        let data = some_anyhow_function()
            .into_streamling()?;

        Ok(Arc::new(MyExec::new(schema)))
    }
}
```

### Error Output Format

When errors are displayed, the full chain is preserved:

```
Error: kafka source 'raw_transactions': failed to create Kafka source

Caused by:
    Execution error: Error: failed to fetch Avro schema from Schema Registry for topic raw.event.transaction

    Caused by:
        Error: Could not get id from response had no other cause, it's retriable: false, it's cached: false
```

This replaces the previous nested `"Execution error: Execution error:"` pattern with clear, hierarchical error messages.

## Upsert Semantics

By default, DataFusion passes data in a columnar format using `RecordBatch` without any additional metadata.
So, in order to support upsert semantics, an additional `_gs_op` column is added to the schema. Unfortunately, this
comes with some challenges mentioned in https://github.com/goldsky-io/streamling/pull/2.

### Batch Deduplication

Every sink configured with a `primary_key` — Postgres, Kafka and ClickHouse — collapses each
batch to the **latest row per key** before writing it. Only the newest state of a row matters to an upsert, so this
saves redundant writes. Sinks with no primary key never deduplicate.

That assumption breaks when rows are **deltas rather than states**. Delta rows are meant to accumulate, so several
of them legitimately share a key and every one has to be written — a retraction and its addition, or two different
entities rolling up to the same aggregate key. Collapsing them silently drops rows and the destination drifts. Set
`deduplicate: false` on those sinks:

```yaml
sinks:
  revenue_rollup:
    type: clickhouse
    from: revenue_deltas
    table: product_revenue_daily
    primary_key: revenue_date,product_id,currency
    append_only_mode: false
    deduplicate: false
```

The primary key still drives everything else it is used for — `ALTER TABLE ... DELETE` keying and `CREATE TABLE`
ordering in ClickHouse, `ON CONFLICT` targeting in Postgres, message keying in Kafka. `deduplicate: false` turns off
the batch collapse and nothing else.

### Compact Decimals

`compact_decimals: true` on a `postgres`, `webhook`, `kafka` (`data_format: json`) or `clickhouse` sink writes
`decimal_arb` values without fractional trailing zeros, as Mirror sinks do. Subgraph CDC topics carry every
graph-node number as `decimal(100, 18)`, so it is meant for pipelines migrated from Mirror. Default: `false`.

| Sink | `false` (default) | `true` |
|---|---|---|
| `postgres` | `NUMERIC(p, s)`, `5.000000000000000000` | `NUMERIC` (new tables), `5`, `1.5`; also for `DECIMAL(p, s)` columns (`Decimal128`/`Decimal256`), so a table the sink creates gets plain `NUMERIC` for them too |
| `webhook`, `kafka` json | `"5.000000000000000000"` | `"5"`, `"1.5"` (still JSON strings) |
| `clickhouse` | p > 76 rejected without `coerce_to: string` | p > 76 → `Decimal(76, s)`; a value that does not fit fails the batch. `coerce_to: string` columns get `"5"`, `"1.5"` |

A `kafka` sink with `data_format: avro` rejects the option: an Avro decimal keeps the scale its schema declares.

uint256-sized values (for example max approvals, 78 digits) exceed `Decimal(76, 18)`, so a `clickhouse` column that
can hold them needs `coerce_to: string`, which writes compact text.

Do not turn the option on for an existing `clickhouse` table whose key includes a `coerce_to: string` decimal column:
new rows get key text `"5"` where old rows hold `"5.000000000000000000"`, so `ReplacingMergeTree` keeps both and
deletes miss the old row.

### Native Arrays

`native_arrays: true` on a `postgres` sink writes a list column as a native Postgres array instead of `JSONB`, as
Mirror sinks do, so a pipeline migrated from Mirror can write into the `text[]` / `bigint[]` columns of the table Mirror
created. Default: `false`.

| Column | `false` (default) | `true` |
|---|---|---|
| list of a scalar (`List`, `LargeList`, `FixedSizeList`) | `JSONB` | `<element type>[]`, e.g. `TEXT[]`, `BIGINT[]`, `NUMERIC[]` |
| struct, map, list (or list of lists) of structs or maps | `JSONB` | `JSONB` (unchanged) |
| list of lists of a scalar, list of retired `streamling.u256` / `streamling.i256` | `JSONB` | rejected at plan time |

As in Mirror:

- A null list is written as an empty array `{}`, not `NULL`.
- A decimal element goes into plain `NUMERIC[]` and loses fractional trailing zeros (`1.50` → `1.5`).
- Text elements lose NUL characters.

A binary element goes into `BYTEA[]`. Any other element type follows the mapping of a top-level column of that type.
Timestamp elements are written as UTC.

## Plugin System

### Overview

Streamling loads native libraries from [npm packages](#install-plugins-from-npm) or [local paths](#load-local-libraries) at startup. It uses [abi_stable](https://docs.rs/abi_stable) to check each library's compatibility with the host. A single library can provide several kinds of plugins.

- **Source plugins**: Generate data to be processed by the pipeline
- **Transform plugins**: Modify data flowing through the pipeline
- **Sink plugins**: Consume data from the pipeline and write it to external systems
- **Preprocessor plugins**: Transform topology configuration before parsing
- **UDF plugins**: Custom scalar functions usable in SQL transforms
- **Side output plugins**: Observe data from sources without modifying the pipeline

### Plugin Pipeline Configuration

Use the operator's registered ID as its `type` in the pipeline. IDs can be bare (`print_sink`) or namespaced (`basic_plugin.random_source`). Supply plugin-specific settings under `options` when needed.

```yaml
sources:
  plugin_data:
    type: basic_plugin.random_source
    options:
      max_rows: "50"
transforms:
  updated_plugin_data:
    from: plugin_data
    type: basic_plugin.filter_transform
    options:
      _gs_op: i
sinks:
  print.updated_plugin_data:
    from: updated_plugin_data
    type: print_sink
    options:
      mode: batch
```

[Partitioned plugins](#partitioned-plugins) also accept `parallelism`.

### Including Plugins

Plugins run native code inside Streamling with access to its credentials. Only install and inspect plugins from publishers you trust.

#### Install plugins from npm

The plugin manager talks to npm registries directly. You can use it without Node.js, npm, or the [npm CLI package](../npm/cli/README.md).
If `streamling --help` doesn't list `plugin`, [upgrade to Streamling 0.6.0 or later](https://github.com/goldsky-io/streamling/releases/latest).

In your pipeline directory, replace the [template](../plugin_examples/template/) package and version below with a published Streamling plugin for your platform.

```bash
streamling plugin add '@acme/streamling-plugin-template@^0.1.0'
streamling plugin list
```

`add` installs the library for your platform. Commit both files it creates so other machines can reproduce the install.

- `streamling-plugins.yaml` records the npm package and requested version or range.
- `streamling-plugins.lock` pins the resolved version, tarball integrity, and library checksums.

`list` opens the libraries and prints their registered IDs. For example, the template registers `template.log_sink`. To log batch sizes in the [quick start](../README.md#quick-start), change `type: print` to `type: template.log_sink` after installing that plugin.

Pipeline startup only loads a manifest when you set `plugin.manifest` in `config.yaml` or pass its path explicitly.

```bash
STREAMLING__PLUGIN__MANIFEST=./streamling-plugins.yaml streamling pipeline.yaml
```

On a new host or in CI, run `streamling plugin install --locked` before starting the pipeline. It verifies
versions and checksums and requires a lockfile entry for every plugin on the target platform.

A self-contained npm package without platform metadata gets a lock entry only for the current host.
For example, a package added on an Apple Silicon Mac can lack a Linux lock entry even if it ships both
libraries. To prepare that lockfile for Linux CI, follow these steps.

1. Start with the manifest and lockfile that work together on the Mac. In `streamling-plugins.yaml`,
   keep exact versions and semver ranges that match the locked versions. Replace any npm tag such as
   `next` with the exact version from `streamling-plugins.lock`. An unlocked install resolves tags again
   and can drop the Mac entry even if the version stays the same.
2. On a host matching the CI platform, check that each plugin uses the registry URL recorded in the
   lockfile, including any scope override in `.npmrc`. Changing registries can select a newer version.
3. Run `streamling plugin install` once. Verify that `git diff -- streamling-plugins.lock` shows only
   the new Linux assets and preserves the locked versions and Mac entries.
4. Commit the updated lockfile and any manifest edits. Run `streamling plugin install --locked` in CI.

Streamling checks the libraries again at startup. Setting `plugin.auto_install` to `true` downloads missing
libraries only for platforms already in the lockfile.

| Task | Command |
| --- | --- |
| Reconcile a hand-edited manifest and update the lockfile | `streamling plugin install` |
| Change the version of a package | `streamling plugin add '@acme/streamling-plugin-template@0.2.0'` |
| Remove a package from both files | `streamling plugin remove @acme/streamling-plugin-template` |

All four subcommands accept `--manifest <path>`. For private registries, use `plugin add --registry <url>` or configure a scope in `.npmrc`. See [RFC 0004](rfcs/0004-plugin-management.md) for authentication, `plugin.allowed_sources`, and the cache layout.

#### Load local libraries

Set `STREAMLING__PLUGIN__PATH` to a shared library (`.so` on Linux, `.dylib` on macOS, `.dll` on Windows) or a directory containing only libraries. Streamling loads every top-level file. Libraries that provide `STREAMLING__PLUGIN__PREPROCESSOR_IDS` register first, in that order. The rest follow by file name.

```bash
# a single plugin library
export STREAMLING__PLUGIN__PATH=/opt/streamling-plugins/libcommunity_plugins.so

# or a directory holding several plugins (all files are loaded)
export STREAMLING__PLUGIN__PATH=/opt/streamling-plugins
```

You can use a local path alongside a manifest. Avoid loading the same plugin twice. A duplicate ID involving a manifest plugin stops startup.

#### Community plugins

The [community bundle](https://github.com/goldsky-io/streamling-community-plugins) includes `s3_sink`, `mysql_sink`, `sqs`, and `s2_sink` in one library. Until `@streamling/plugin-community` is published on npm, use the prebuilt GitHub release for your platform.

1. Get the prebuilt library for your platform from the [releases page](https://github.com/goldsky-io/streamling-community-plugins/releases) and extract it:
   ```bash
   # latest release — swap linux-x86_64 for darwin-aarch64, darwin-x86_64,
   # linux-aarch64, or windows-x86_64 (.zip) as needed
   curl -L -o community-plugins.tar.gz \
     https://github.com/goldsky-io/streamling-community-plugins/releases/latest/download/community-plugins-linux-x86_64.tar.gz
   tar xzf community-plugins.tar.gz   # → libcommunity_plugins.so
   ```
   No prebuilt binary for your platform? Build from source: `git clone https://github.com/goldsky-io/streamling-community-plugins && cd streamling-community-plugins && just build-release` → `target/release/libcommunity_plugins.so`.
2. Point the runtime at the library:
   ```bash
   export STREAMLING__PLUGIN__PATH=./libcommunity_plugins.so
   ```
3. Reference a plugin by its id in your pipeline. For example, write to S3 as Parquet:
   ```yaml
   sinks:
     to_s3:
       type: s3_sink
       from: my_source
       options:
         bucket: my-bucket
         region: us-east-1
   ```
   AWS credentials are required and best passed via the `STREAMLING__PLUGIN__S3_SINK__ACCESS_KEY_ID` / `...SECRET_ACCESS_KEY` environment variables (they take precedence over YAML). See the community-plugins README for the full option tables of each sink.

To write and distribute your own plugin, see [Building Plugins](#building-plugins).

### Message-based Interface

Communication between Streamling and plugins happens through a message-based interface built on crossbeam channels. Each plugin receives three channels:

1. **Input Channel**: Receives messages from the host
2. **Output Channel**: Sends messages back to the host
3. **Metrics Channel**: Sends metrics from the plugin to the host

The message protocol is defined by the `PluginMsg` enum:

```rust
pub enum PluginMsg {
    Init,
    NextBatch { data: SafeArrowArray },
    CheckpointMarker { epoch: PluginCheckpointEpoch },
    CheckpointAck { epoch: PluginCheckpointEpoch },
    CheckpointFinalizer { epoch: PluginCheckpointEpoch },
    Terminate,
    Topology { config: RString },
    Error { message: RString },
}
```

Key messages include:

- `Init`: Sent to initialize the plugin
- `NextBatch`: Contains an Arrow RecordBatch for processing
- `CheckpointMarker`/`CheckpointAck`/`CheckpointFinalizer`: Support Streamling's checkpointing system
- `Terminate`: Graceful shutdown signal
- `Topology`: Sends topology configuration to preprocessor plugins
- `Error`: Error response from a plugin

This design allows plugins to process data incrementally and supports the full range of Streamling's reliability features.

### FFI

The core plugin interface is defined by the `PluginModule` struct:

```rust
pub struct PluginModule {
  /// Function to initialize the plugin, called only once per plugin module.
  pub init: extern "C" fn(
    logging: PluginLogging,
  ) -> RResult<PluginRuntimeConfiguration, PluginInitializationError>,

  /// Function to create a plugin instance, e.g. a source, transform, or sink.
  pub create: extern "C" fn(
    plugin_id: RString,
    input_schema: ROption<SafeArrowSchema>,
    options: PluginOptions,
    runtime: PluginAsyncRuntimeObj,
    state_backend_config: PluginStateBackendConfig,
    message_channels: PluginChannels,
  ) -> RResult<PluginResult, PluginInitializationError>,

  /// Returns UDF descriptors provided by this plugin. Can return an empty vector.
  pub udf_descriptors:
    extern "C" fn() -> RResult<RVec<PluginUdfDescriptor>, PluginInitializationError>,

  /// Returns side output descriptors provided by this plugin. Can return an empty vector.
  pub side_output_descriptors:
    extern "C" fn() -> RResult<RVec<PluginSideOutputDescriptor>, PluginInitializationError>,
}
```

Plugins must implement these functions:

1. `init`: Called once when the plugin is loaded. It returns a `PluginRuntimeConfiguration`, which contains available plugin ids and optional per-plugin channel capacity hints.
2. `create`: Called to create a new plugin instance with a specific plugin id.
3. `udf_descriptors`: Returns descriptors for any UDFs the plugin provides.
4. `side_output_descriptors`: Returns descriptors for any side outputs the plugin provides.

### Async Runtime Support

Tokio's runtime can't be passed over FFI, so it can't be shared with the plugins directly. Plugins may choose to either:

- Use the provided `PluginAsyncRuntime` (described below) trait, as well as the corresponding `PluginAsyncRuntimeObj` trait object,
  to perform asynchronous operations. This runtime is created on the host side and shared by all plugins. It allows to use
  resources efficiently, but it also limits async operations to the provided interface.
- Initialize and use their own Tokio async runtime.

The `PluginAsyncRuntime` trait uses [async-ffi](https://docs.rs/async-ffi) to pass futures across the plugin boundary.

```rust
pub trait PluginAsyncRuntime: Send + Sync + Clone {
    fn spawn(&self, fut: FfiFuture<()>) -> FfiFuture<()>;
    fn sleep(&self, dur: RDuration) -> FfiFuture<()>;
    fn timeout(&self, dur: RDuration, fut: FfiFuture<()>) -> FfiFuture<RResult<(), ()>>;
    fn block_on(&self, fut: FfiFuture<()>);
    fn yield_now(&self) -> FfiFuture<()>;
}
```

It's also possible to use plugin-specific Tokio runtime via the `PluginAsyncRuntime` trait. The high-level API described
below provides `init_plugin_with_async_runtime!()` macro just for that.

### Data Handling with Arrow

Data flows between Streamling and plugins as Arrow RecordBatches, providing efficient columnar data processing.
The `SafeArrowArray` type enables safe passage of Arrow data across the FFI boundary:

```rust
pub struct SafeArrowArray {
    pub array: FFI_ArrowArray,
    pub schema: SafeArrowSchema,
}
```

Conversion functions handle the transformation between Arrow RecordBatches and the FFI-safe representation.

### State Backend Support

`PluginStateBackendConfig` containing the application namespace and the serialized state backend configuration is passed
to the plugins. From there, `PluginStateBackendFactory` can be used to create a state backend factory for plugins. After
that, the factory can be used just like a regular state backend factory (refer to the `State Backends` section above).

NOTE: state backends typically require a Tokio runtime to be initialized, so plugins should enable async support before
using them.

### Plugin Metrics

Plugins receive a `PluginMetricsRecorder` that allows emitting metrics back to the host via a dedicated metrics channel. The host processes these metrics and integrates them with the Streamling telemetry system.

Available methods:

- `record_count(name, value)` / `record_count_w_tags(name, value, tags)`: Record counter metrics.
- `record_latency(name, duration)` / `record_latency_w_tags(name, duration, tags)`: Record latency/histogram metrics.
- `record_gauge(name, value)` / `record_gauge_w_tags(name, value, tags)`: Record gauge metrics.

Tags are provided as `Vec<(&str, &str)>` key-value pairs.

### High-Level API

While plugins can work directly with the message-based interface, Streamling provides convenient higher-level traits that simplify plugin development.

#### Core Operator Traits

```rust
#[async_trait]
pub trait SourcePlugin: SupportsGracefulShutdown + Send + Sync {
    async fn initialize(&self) -> Result<(), PluginError>;
    fn output_schema(&self) -> Result<SchemaRef, PluginError>;
    /// Return an empty batch to indicate missing data if needed.
    async fn generate_batch(&self) -> Result<RecordBatch, PluginError>;
    /// Returning a successful result indicates that the checkpoint marker was processed
    /// successfully, and the mark should be propagated downstream.
    async fn process_checkpoint_marker(&self, epoch: CheckpointEpoch) -> Result<(), PluginError>;
    async fn process_checkpoint_finalizer(&self, epoch: CheckpointEpoch) -> Result<(), PluginError>;
    /// See "Source positions". `None` by default.
    fn restorable(&self) -> Option<&dyn RestorableSource>;
}

#[async_trait]
pub trait TransformPlugin: SupportsGracefulShutdown + Send + Sync {
    /// See "Source positions". `true` by default.
    fn keeps_state(&self) -> bool;
    async fn initialize(&self) -> Result<(), PluginError>;
    fn output_schema(&self) -> Result<SchemaRef, PluginError>;
    /// Return an empty batch to indicate missing data if needed.
    async fn process_batch(&self, data: RecordBatch) -> Result<RecordBatch, PluginError>;
    /// Returning a successful result indicates that the checkpoint marker was processed
    /// successfully, and the mark should be propagated downstream.
    async fn process_checkpoint_marker(&self, epoch: CheckpointEpoch) -> Result<(), PluginError>;
    async fn process_checkpoint_finalizer(&self, epoch: CheckpointEpoch) -> Result<(), PluginError>;
}

#[async_trait]
pub trait SinkPlugin: SupportsGracefulShutdown + Send + Sync {
    async fn initialize(&self) -> Result<(), PluginError>;
    async fn process_batch(&self, data: RecordBatch) -> Result<(), PluginError>;
    /// Returning a successful result indicates that the checkpoint marker was processed
    /// successfully, and an acknowledgment should be sent back to the source.
    async fn process_checkpoint_marker(&self, epoch: CheckpointEpoch) -> Result<(), PluginError>;
    async fn process_checkpoint_finalizer(&self, epoch: CheckpointEpoch) -> Result<(), PluginError>;
}
```

`SupportsGracefulShutdown` is a small trait that allows plugins to handle graceful shutdown by implementing these methods:

```rust
#[async_trait]
pub trait SupportsGracefulShutdown {
    /// Returns true if the plugin is still running.
    fn is_running(&self) -> bool;
    /// Attempts to gracefully shut down the plugin.
    async fn terminate(&self) -> Result<(), PluginError>;
}
```

Typical implementation would rely on an `AtomicBool` to track the running state.

#### Preprocessor Trait

Preprocessors transform the raw topology configuration string before it is parsed. This enables dynamic configuration generation.

```rust
#[async_trait]
pub trait PreprocessorPlugin: Send + Sync {
    async fn preprocess_topology(&self, config: String) -> Result<String, PluginError>;
}
```

Preprocessors are configured via the application config:

```yaml
plugin:
  preprocessor_ids:
    - my_preprocessor
  preprocessor_options:
    my_preprocessor:
      key: value
```

Each preprocessor's options are passed to the plugin. The host also reads one key
from them:

- `topology_response_timeout_secs`: how long the host waits for the plugin's
  topology response, as a positive integer of seconds. Default: `120`. Any other
  value fails startup with a configuration error.

Set an option through the environment with
`STREAMLING__PLUGIN__PREPROCESSOR_OPTIONS__<PREPROCESSOR_ID>__<KEY>`, for example
`STREAMLING__PLUGIN__PREPROCESSOR_OPTIONS__SUBGRAPH_ENTITY_PREPROCESSOR__TOPOLOGY_RESPONSE_TIMEOUT_SECS=600`.

Preprocessors run in the configured order. An id that is not registered by the
loaded plugin bundle is skipped with a warning. This allows shared configuration
to add preprocessors without breaking older images that do not include them.
Under `--validate`, the warning appears in the JSON `warnings` array.

A pipeline that depends on a skipped preprocessor may still fail later when its
topology is validated. Missing-plugin errors list the ids available in the loaded
bundle to make version mismatches easier to diagnose.

#### Side Output Trait

Side outputs observe data from sources without modifying the pipeline. Unlike other plugin types, side outputs use direct FFI invocation (no channels). One instance is created per source.

```rust
pub trait SideOutputPlugin: Send + Sync {
    fn process_batch(&self, batch: &RecordBatch) -> Result<(), String>;
    fn shutdown(&self);
}
```

Side outputs are configured via the application config:

```yaml
plugin:
  side_output_ids:
    - my_side_output
  side_output_options:
    my_side_output:
      key: value
```

#### UDF Plugins

UDF (User Defined Function) plugins provide custom scalar functions that can be used in SQL transforms. They implement DataFusion's `ScalarUDFImpl` trait and are registered globally when the plugin is loaded.

#### Dispatchers

Dispatcher types automatically handle the message loop and channel communication, allowing plugin developers to focus on business logic:

- `SourcePluginDispatcher`: Manages message flow for source plugins
- `TransformPluginDispatcher`: Manages message flow for transform plugins
- `SinkPluginDispatcher`: Manages message flow for sink plugins
- `PreprocessorPluginDispatcher`: Manages message flow for preprocessor plugins

#### Registration Macros

Helper macros make it easy to implement the plugin interface:

- `register_plugin_source!("<plugin_id>", <SourcePlugin>);` to register a source plugin.
- `register_plugin_transform!("<plugin_id>", <TransformPlugin>);` to register a transform plugin.
- `register_plugin_sink!("<plugin_id>", <SinkPlugin>);` to register a sink plugin.
- `register_partitioned_plugin_source!`, `register_partitioned_plugin_transform!`, and `register_partitioned_plugin_sink!` (same arguments) to register a plugin that runs one instance per stream; see [Partitioned Plugins](#partitioned-plugins).
- `register_plugin_preprocessor!("<plugin_id>", <PreprocessorPlugin>);` to register a preprocessor plugin.
- `register_plugin_udf!(<ScalarUDFImpl>);` to register a UDF from a type implementing `ScalarUDFImpl` + `Default`.
- `register_plugin_udf_fn!(<factory_fn>);` to register a UDF from a factory function returning `ScalarUDF`.
- `register_plugin_side_output!("<id>", <SideOutputPlugin>);` to register a side output plugin.
- `register_plugin_table_backend!("<id>", <TableBackendPlugin>);` to register a table backend; see [Table Backends](#table-backends).
- `init_plugin!();` or `init_plugin_with_async_runtime!();` to finalize the plugin definition. The latter creates a plugin-specific Tokio runtime.

Plugin id consists of a namespace (optional) and a name, separated by a dot (e.g., `basic_plugin.random_source`). The namespace allows grouping related plugins together, which can help avoid naming conflicts and organize plugins logically.

Any number of `register_plugin_*` macros can be called, e.g. to register multiple transforms.

When using macros, `SourcePlugin` constructor (`new`) will receive the async runtime (see `Async Runtime Support` section),
state backend factory (see `State Backend Support` section), metrics recorder (see `Plugin Metrics` section), and the
options map as parameters. `TransformPlugin` and `SinkPlugin` constructors will also receive the input schema as the
first parameter.

```rust
// Source constructor signature
fn new(
    rt: PluginAsyncRuntimeObj,
    state_backend_factory: PluginStateBackendFactory,
    metrics_recorder: PluginMetricsRecorder,
    options: HashMap<String, String>,
) -> Self

// Transform and Sink constructor signature (adds input_schema as first param)
fn new(
    schema: SchemaRef,
    rt: PluginAsyncRuntimeObj,
    state_backend_factory: PluginStateBackendFactory,
    metrics_recorder: PluginMetricsRecorder,
    options: HashMap<String, String>,
) -> Self
```

### Table Backends

A table backend stores the [`table`](#tables) transforms that select it with `backend_type: <id>`, and their aggregates. The host does the rest: it parses the changelog, runs the windows, maintains the aggregates and aligns checkpoint markers. What stays in memory, what is evicted and how tables survive a restart is up to the backend.

Implement `streamling_plugin::api::table::TableBackendPlugin` and register it with `register_plugin_table_backend!`. There is one instance per pipeline, created with the app config's `table.backends.<id>` as options. Its `table(name)` returns each table's `TableBackend`, so tables can share a memory limit and one atomic commit:

| Call | Purpose |
| --- | --- |
| `create(context, options, metrics)` | Checks the options. Must not connect: a dry run stops here. |
| `durable()` | Whether tables survive a restart; default `true`. A durable backend's pipelines get the checks under [Table recovery](#table-recovery). |
| `open()` | Takes ownership of the application's rows and returns the last committed epoch, with the source positions of that commit. Retried while it fails retriably, for example while the previous process still holds a lock. |
| `table(name)` | The storage of one table, holding its last committed rows. |
| `commit(epoch, live, positions)` | Makes every prepared change durable at once, together with `positions`, which replace those of the last commit. The finalizer is sent only after it returns `true`; `false` means a later prepared epoch covers this one. An error fails the pipeline. |
| `checkpoint_wanted()` | Resolves when the backend wants a checkpoint early. |

`context.definition` is what decides the content of the rows, as JSON (see [Table recovery](#table-recovery)). A durable backend must save it and refuse rows of another definition, which `table_store::check_definition` does with an error that says what changed.

A store holds namespaces: keyed sets of rows with a schema. Every apply is one transaction (`begin`, then `write`, `evict_below`, `scan`, `get` and `set_meta`, then `commit`), and gets the next version; the mark of version `v` is `v + 1`. The contract:

1. **Atomicity.** A transaction's writes become visible at `commit` all at once, or never. Lookups never see uncommitted writes, and dropping a transaction rolls it back.
2. **Ordering.** The host never begins two transactions on one store at once. Versions only increase, across restarts too; a rolled-back version may be reused.
3. **As-of reads.** `lookup` at mark `M` returns each key's state before the first version at or after `M` that changed it, or its current row. Reads are repeatable.
4. **Journal.** A versioned namespace journals each changed key once per transaction, with its row before it; evictions are journaled like deletes. Unversioned namespaces keep no journal.
5. **Floor.** `finalize(horizon, trim: true)` drops the journal below `horizon` and raises the floor to it; a read below the floor fails, atomically with the read. Without `trim` the floor stays. The floor never goes down.
6. **Single writer.** A durable backend never lets two processes write one store: `open` waits for the store, failing retriably, and an apply fails once another writer shows up.
7. **Errors** carry a `retriable` flag. Connection failures are retriable. A retriable failure leaves the store as if the transaction never began, or, after an unknown commit outcome, committed: the host re-runs the same apply either way.
8. **Meta** is opaque bytes per key, written in transactions and returned by `open`.
9. **Durability.** `prepare(epoch)` stages every version committed so far; nothing commits until it returns. Once the plugin's `commit(epoch, ..)` returns, those versions survive a crash, together with every other table's. After a restart a store holds exactly the rows of the last committed epoch, and `open` returns exactly its positions.

#### Building on `table_store`

`streamling_plugin::table_store` is an in-memory implementation of this contract to build on:

- `InMemoryBackend` is a complete `TableBackend` that never evicts, with a no-op `prepare`. It is what `in_memory` runs on.
- `EvictingTable` adds eviction and checkpoints for a durable backend. It tracks which rows changed since the last commit, and drops committed rows from memory, least recently used first, while the tables sharing its `Budget` are over their limit. Changed rows stay in memory until they are committed, so usage can exceed the limit until the next checkpoint. The backend supplies `ColdStorage`: fetch encoded rows by key hash, page through them, and optionally `scan_range`, which pages through the rows below a bound by the `SavedRow::range` they were saved with. Index that value: a window's pass then reads only the rows it expires, and without it every row that isn't in memory. A read of storage that has moved to another epoch fails rather than mixing rows. Rows are saved as JSON that reads back bit for bit; a namespace with a type that can't, such as an interval or a map without string keys, is refused when it is created.

In a backend's `prepare`, lock the table with `EvictingTable::lock`, write `changes()`, `dropped_namespaces()` and `catalog()` to storage, then call `mark_staged(epoch)`. After its transaction commits, call `mark_committed(epoch)`. On restart, load the catalog and the key hashes with `restore` and `restore_key`. `Budget::pressure` resolves when evicting needs a checkpoint first, which is what `checkpoint_wanted` should wait for.

With the `table-testing` feature, `table_store::testing::conformance` checks a backend against the contract above, and `testing::MemoryTables` is a small durable backend to copy from.

### Partitioned Plugins

A source, transform, or sink registered with `register_plugin_*!` is **single-stream**: the host runs one instance of it, and merges a transform's or sink's input into one stream. A **partitioned** plugin runs one instance per physical stream, each with its own channels, so it scales with the node's `parallelism`. Use it when shards of the stream can be processed independently: a source with native shards, or a transform or sink whose work can be split by key.

#### Creating a Partitioned Plugin

Implement the regular operator trait (`SourcePlugin`, `TransformPlugin`, or `SinkPlugin`), plus its partitioned counterpart:

```rust
pub trait PartitionedSourcePlugin: SourcePlugin + Sized + 'static {
    fn describe(
        options: &HashMap<String, String>,
    ) -> Result<SourceDescription, PluginInitializationError>;

    fn create(
        context: PluginInstanceContext,
        runtime: PluginAsyncRuntimeObj,
        state_backend_factory: PluginStateBackendFactory,
        metrics_recorder: PluginMetricsRecorder,
        options: HashMap<String, String>,
    ) -> Result<Self, PluginInitializationError>;
}

pub trait PartitionedTransformPlugin: TransformPlugin + Sized + 'static {
    fn describe(
        input_schema: SchemaRef,
        options: &HashMap<String, String>,
    ) -> Result<TransformDescription, PluginInitializationError>;

    fn create(
        context: PluginInstanceContext,
        input_schema: SchemaRef,
        runtime: PluginAsyncRuntimeObj,
        state_backend_factory: PluginStateBackendFactory,
        metrics_recorder: PluginMetricsRecorder,
        options: HashMap<String, String>,
    ) -> Result<Self, PluginInitializationError>;
}

// PartitionedSinkPlugin: SinkPlugin has the same shape as the transform,
// with `describe` returning a SinkDescription.
```

- `describe` runs at planning time, before any instance exists. It validates the options and reports what the host needs to plan the node: the output schema (sources and transforms), labels, how the input must be placed (transforms and sinks), and a `PartitionCount`. It must not open connections that outlive the call or reserve durable resources; read-only schema discovery is fine.
- `create` replaces the single-stream `new` constructor and is called once per partition. `PluginInstanceContext` carries the node's `reference_name`, and this instance's `partition_index` out of `partition_count`. Every instance must produce the schema and labels `describe` reported.

The description types:

- `PartitionCount { minimum, maximum, preferred }`: the widths the plugin can run with. `PartitionCount::default()` accepts any width. `preferred` is the width a source runs with when the pipeline doesn't set `parallelism` (e.g. its native shard count); transforms and sinks ignore it.
- `InputPlacement` (transforms and sinks): how the host splits the input across instances. `ByPrimaryKey` sends all rows of a primary key to the same instance, `ByColumns(columns)` does the same for the given columns, and `RoundRobin` spreads rows evenly.

Register it with `register_partitioned_plugin_source!`, `register_partitioned_plugin_transform!`, or `register_partitioned_plugin_sink!`. They take the same arguments as `register_plugin_*!`, and both kinds can be registered in one library:

```rust
impl PartitionedSinkPlugin for ShardedSink {
    fn describe(
        _input_schema: SchemaRef,
        options: &HashMap<String, String>,
    ) -> Result<SinkDescription, PluginInitializationError> {
        if !options.contains_key("endpoint") {
            return Err(PluginInitializationError::Configuration(
                "option 'endpoint' is required".into(),
            ));
        }
        Ok(SinkDescription {
            labels: vec![],
            input_placement: InputPlacement::ByPrimaryKey,
            partition_count: PartitionCount { maximum: Some(16), ..PartitionCount::default() },
        })
    }

    fn create(
        context: PluginInstanceContext,
        input_schema: SchemaRef,
        rt: PluginAsyncRuntimeObj,
        state_backend_factory: PluginStateBackendFactory,
        metrics_recorder: PluginMetricsRecorder,
        options: HashMap<String, String>,
    ) -> Result<Self, PluginInitializationError> {
        // Writes shard `context.partition_index` of `context.partition_count`.
        ShardedSink::new(context, input_schema, rt, state_backend_factory, metrics_recorder, options)
    }
}

register_partitioned_plugin_sink!("my_plugin", "sharded_sink", ShardedSink);
init_plugin_with_async_runtime!();
```

`plugin_examples/basic/src/partitioned.rs` has a complete source, transform, and sink.

How instances behave at runtime:

- **State.** `state_backend_factory.create()` is scoped to the instance's partition (keyed `{reference_name}[{partition_index}]`), so instances never see each other's state. `create_shared()` returns state shared by every instance of the node; instances write it concurrently, so they must coordinate (e.g. through distinct keys). Partition-scoped state is not redistributed when the width changes: after a restart with a different `parallelism`, instance `i` still reads partition `i`'s state while receiving different keys. Keep state that must survive rescaling in `create_shared()`.
- **Checkpoints.** Each instance sees one copy of every checkpoint marker on its own stream. A sink instance acks from `process_checkpoint_marker` as usual, once its data is durable; the host acks the epoch only after every instance has.
- **Failures.** An error from any instance fails the pipeline.

#### Pipeline Configuration

A partitioned plugin node is configured like any plugin node, plus an optional `parallelism`: the number of instances. Set it on the node itself; a `parallelism` inside `options:` is ignored.

| Node      | Without `parallelism`                                  | With `parallelism: N`                           |
|-----------|--------------------------------------------------------|-------------------------------------------------|
| Source    | the plugin's `preferred` count, or 1                   | N instances                                     |
| Transform | one instance per stream of its input                   | its input is repartitioned into N streams       |
| Sink      | one instance per stream of its input                   | its input is repartitioned into N streams       |

The resulting width must be within the plugin's `PartitionCount`, or planning fails. A single-stream plugin rejects `parallelism` above 1.

Before stream `i` reaches instance `i`, the host places the input rows as the plugin declared:

- `ByPrimaryKey` uses the node's `primary_key`, or the upstream node's key when the node sets none. A transform's `primary_key` describes its output, so it is used only when the transform's input has all of its columns; otherwise the upstream node's key is used. Planning fails if no usable key is found.
- `ByColumns` requires every listed column to be in the input schema.
- `RoundRobin` needs no configuration.

Sinks that read the same node share one exchange, so they run at one width: the largest `parallelism` among them, or the input's width if none sets it. A partitioned plugin sink fails planning if its own `parallelism` differs from that width. The whole group runs on a single stream if any of its sinks is single-stream or if they declare different primary keys.

This pipeline uses the example plugins from `plugin_examples/basic`:

```yaml
sources:
  numbers:
    type: basic_plugin.partitioned_source
    rows: "100"
    parallelism: 4         # 4 source instances
    primary_key: id

transforms:
  tagged:
    type: basic_plugin.partitioned_transform
    from: numbers          # no parallelism: 4 instances, one per source stream
    primary_key: id

sinks:
  files:
    type: basic_plugin.partitioned_file_sink
    from: tagged
    parallelism: 2         # the 4 streams are repartitioned by `id` into 2
    output_dir: /tmp       # an existing directory; each instance writes files-<partition>.csv
```

### Examples

The project includes example plugins that demonstrate different implementation approaches:

#### Basic Example

A complete plugin implementation using the high-level API:

```rust
// From plugin_examples/basic/src/lib.rs
mod sink;
mod source;
mod transform;

use crate::sink::PrintSink;
use crate::source::RandomSource;
use crate::transform::FilterTransform;
use streamling_plugin::{
  init_plugin_with_async_runtime, register_plugin_sink, register_plugin_source,
  register_plugin_transform,
};

// using namespace and name; this would be "basic_plugin.random_source" in the topology
register_plugin_source!("basic_plugin", "random_source", RandomSource);
register_plugin_transform!("basic_plugin", "filter_transform", FilterTransform);
// using name only
register_plugin_sink!("print_sink", PrintSink);
init_plugin_with_async_runtime!();
```

#### Source Plugin Example

The RandomSource example shows how to implement a data generator:

```rust
// From plugin_examples/basic/src/source.rs
pub struct RandomSource {
    rt: PluginAsyncRuntimeObj,
    schema: SchemaRef,
    options: HashMap<String, String>,
    max_rows: usize,
    row_count: AtomicUsize,
}

#[async_trait]
impl SourcePlugin for RandomSource {
    async fn initialize(&self) -> Result<(), PluginError> {
        Ok(())
    }

    async fn generate_batch(&self) -> Result<RecordBatch, PluginError> {
        self.rt.sleep(RDuration::from_secs(1)).await;

        // Generate random data as a RecordBatch
        // ...

        Ok(batch)
    }

    // Checkpoint handling methods
    // ...
}
```

#### Transform Plugin Example

The FilterTransform example demonstrates data transformation:

```rust
// From plugin_examples/basic/src/transform.rs
pub struct FilterTransform {
    schema: SchemaRef,
    options: HashMap<String, String>,
}

#[async_trait]
impl TransformPlugin for FilterTransform {
    async fn process_batch(&self, batch: RecordBatch) -> Result<RecordBatch, PluginError> {
        if batch.num_rows() == 0 {
            return Ok(batch);
        }

        // Apply filtering logic based on options
        // ...

        Ok(filtered_batch)
    }

    // Other required methods
    // ...
}
```

#### Low-Level Example

For developers who need more control, direct interaction with the message channels is possible:

```rust
// From plugin_examples/low_level/src/sink.rs
pub struct PrintSink {
    schema: SchemaRef,
    options: HashMap<String, String>,
    channels: PluginChannels,
}

impl PrintSink {
    pub async fn start(&self, runtime: PluginAsyncRuntimeObj) -> Result<(), DataFusionError> {
        loop {
            match self.channels.input.receiver.recv().map(|m| m.into_enum()) {
                Ok(Ok(PluginMsg::Init)) => {
                    // Handle initialization
                }
                Ok(Ok(PluginMsg::NextBatch { data })) => {
                    let batch: RecordBatch = data.into();
                    // Process the batch
                }
                // Handle other message types
                // ...
            }
        }
    }
}
```

### Building Plugins

To build a plugin (using the high-level API):

1. Create a new Rust crate with `crate-type = ["cdylib"]` in Cargo.toml
2. Implement one or more plugin traits: `SourcePlugin`, `TransformPlugin`, `SinkPlugin`, `PreprocessorPlugin`, `SideOutputPlugin`, or `ScalarUDFImpl` (for UDFs).
3. Use registration macros to register plugin components.
4. Call `init_plugin!()` or `init_plugin_with_async_runtime!()` to finalize.
5. Build with `cargo build`

For local development, [load the shared library](#load-local-libraries) with `STREAMLING__PLUGIN__PATH`.

To publish on npm, start with the [plugin template](../plugin_examples/template/). Run `just package` in the template directory to build and inspect the host tarballs under `dist/tarballs/`. The [reusable release workflow](../.github/workflows/plugin-release.yml) verifies the libraries and publishes platform packages before the package that references them. Pin the workflow to a Streamling release that includes both the workflow and `streamling plugin list`.

### AI Authoring Skills

The [plugin authoring skills](../skills/) help coding agents implement sources, sinks, transforms, preprocessors, and UDFs. They cover registration, constructors, [checkpoint handling](#checkpointing-support), errors, configuration, and secrets.

| Skill | Covers |
|---|---|
| `streamling-plugin-basics` | crate setup, registration macros, constructor contracts, lifecycle, async runtime, errors, options/secrets, metrics, state — **start here** |
| `streamling-source-plugin` | `SourcePlugin`, `_gs_op`, `generate_batch`, resumable pagination, backpressure |
| `streamling-sink-plugin` | `SinkPlugin`, lazy client init, batched writes with retry + partial-failure handling, checkpoint acks |
| `streamling-transform-plugin` | `TransformPlugin`, `process_batch`, arrow-compute filtering |
| `streamling-udf-plugin` | DataFusion scalar UDFs — `ScalarUDFImpl`, `invoke_with_args`, calling custom functions from SQL |
| `streamling-advanced-plugins` | preprocessors, side outputs, multi-kind crates, low-level FFI |

#### Installing the skills

Each skill is `<name>/SKILL.md`. Symlink the ones you want into your coding agent's personal skills directory (they then stay in sync with the repo):

| Agent | Skills directory |
|---|---|
| Claude Code | `~/.claude/skills/` |
| Codex, GitHub Copilot CLI, Gemini CLI | `~/.agents/skills/` (cross-runtime alias) |

```bash
cd /path/to/streamling
for d in skills/streamling-*; do
  for dir in ~/.claude/skills ~/.agents/skills; do
    mkdir -p "$dir" && ln -sf "$(pwd)/$d" "$dir/$(basename "$d")"
  done
done
```

Skills are discovered at agent **startup** — restart your session after installing. See [`skills/README.md`](../skills/README.md) for the full per-agent path table (incl. `~/.codex`, `~/.copilot`, `~/.gemini`, Antigravity), a copy/freeze option, and verification steps.

### Checkpointing Support

Plugins participate in the same [at-least-once delivery protocol](#checkpointing) as built-in operators.
Checkpoint messages travel alongside data.

1. `CheckpointMarker` tells a source to record its position and a sink to flush pending writes.
2. `CheckpointAck` confirms a successful flush. The sink dispatcher sends it when `process_checkpoint_marker` returns success, so wait for writes to complete before returning.
3. `CheckpointFinalizer` tells sources they can commit their recorded positions.

#### Source positions

Beside [tables on a durable backend](#table-recovery), the position of a source belongs in the commit of the tables. A source plugin takes part by returning itself from `SourcePlugin::restorable()` and implementing `RestorableSource`:

- `position()` returns, as JSON, the position right behind the batches that `generate_batch` returned so far: not a row less, not a row more. It is called after each `process_checkpoint_marker`, and once more when the source ends. A source that can take rows back, for example after a reorg, includes what it needs to do so after a restart.
- After a restart, `get()` of the state backend that `state_backend_factory.create()` made returns that position, so it has to be the JSON of what the source saves there. The state backend's own copy, which can be older or newer, is not read. The first `put()` ends this.
- An instance of a partitioned source does the same for its partition. Such a source has to keep its `parallelism` as long as the tables live.

`has_durable_tables()` on the factory and its backends tells whether the pipeline has such tables. Without them, `position()` is never called and nothing changes.

After a restart, a transform only gets the rows behind the last commit, so one that remembers anything from earlier rows would put wrong rows into the tables. `TransformPlugin::keeps_state()` says so by default, and the host then refuses the transform beside tables on a durable backend. Return `false` if the output for a batch depends on that batch and the options only.

Both work between any two versions of host and SDK: a plugin built with an SDK without them counts as a source without a position, or as a transform with state, and an older host ignores them.

A restart can replay writes, including calls to external services. Make these operations idempotent, for example by passing a stable event ID as an idempotency key.

### Channel Capacity Tuning

Plugins can declare default channel capacities using macros:

- `set_plugin_input_buffer!("<plugin_id>", <capacity>);`: Set input channel capacity.
- `set_plugin_output_buffer!("<plugin_id>", <capacity>);`: Set output channel capacity.

The global default can also be set via the `STREAMLING__PLUGIN__CHANNEL_CAPACITY` environment variable.

### Performance Considerations

- **Batch Size**: Adjust the batch size for optimal performance. Larger batches reduce overhead but increase latency.
- **Message Handling**: Process messages efficiently to avoid blocking the pipeline.
- **Data Conversion**: Minimize conversions between Arrow and native formats.
- **Resource Usage**: Be mindful of memory and CPU usage in plugin implementations.

## Profiling

### Profiling locally

You can profile application runs, unit and integration tests with [flamegraph](https://github.com/flamegraph-rs/flamegraph) locally.

[Install it](https://github.com/flamegraph-rs/flamegraph?tab=readme-ov-file#installation) first, then [run many scenarios](https://github.com/flamegraph-rs/flamegraph?tab=readme-ov-file#examples), e.g. profiling an integration test:

```bash
cargo flamegraph --test pipeline
```

### Profiling in Kubernetes

The project can be configured to be profiled with `perf`:

- If running in Kubernetes, you may need to update `securityContext`:
  - `capabilities.add: SYS_ADMIN` to allow using `perf` inside the container
  - `privileged: true` to allow access to kernel symbols (required for call graphs)
- Uncomment the following section in the Cargo.toml file:
  ```toml
  [profile.release]
  debug = true
  ```
  and wait until the build is ready. Ideally, this should be automated (e.g. we should have a separate Github Action for
  this).
- (Recommended) deploy without memory or ephemeral storage limits.
- Connect to a pod.
- Run `echo -1 | tee /proc/sys/kernel/perf_event_paranoid` and `echo 0 | tee /proc/sys/kernel/kptr_restrict`.
- Run `perf`: `perf record -p 1 --call-graph dwarf -F 99 -- sleep 15` (where `1` is the PID of the process). Time and
  frequency can be adjusted.
- Run `perf script --no-inline > out.perf`.
- Copy the `out.perf` file locally with `kubectl cp`.
- Checkout https://github.com/brendangregg/FlameGraph repo.
- Run `$PATH_TO_REPO/FlameGraph/stackcollapse-perf.pl out.perf > out.folded`.
- Run `$PATH_TO_REPO/FlameGraph/flamegraph.pl out.folded > out.svg`.
- Open `out.svg` in a browser.
- Enjoy the flamegraphs!

#### perf binary

Note: the `perf` binary may need to be compiled from scratch for the version of the linux kernel used in the Kubernetes cluster.

Instructions for compiling can be found [here](https://gist.github.com/sap1ens/827558883e1bd01709a52a4dedd2f10a).

## Benchmarking

An end-to-end throughput benchmark drives the real `streamling` binary through `Kafka (Avro/CDC) → SQL transform → blackhole sink` against the local k3s stack and reports records/sec. It is meant to catch performance regressions between releases, not to microbenchmark individual operators.

The harness lives in the `streamling-bench` crate and reuses the e2e stack (Redpanda + Prometheus). It runs two scenarios:

- `avro_cdc_projection` — projects/computes every row (selectivity 1.0).
- `avro_cdc_filter` — a predicate that passes ~10% of rows (selectivity 0.1).

### Running locally

First bring up the local environment (see [Using k3s for Local Development](#using-k3s-for-local-development)):

```bash
just env-setup
```

Then run the benchmark. It is **report-only** — it prints a comparison against the baseline but never fails on a regression:

```bash
# Both scenarios with defaults (5M records, 5 measured iterations + 1 warmup).
just bench

# A quick run with fewer records/iterations.
just bench --records 500000 --iterations 3 --warmup 1

# A single scenario.
just bench --scenario avro_cdc_filter
```

Each measured iteration re-reads the topic and reports:

- **Input throughput** — `records / wall_clock` (the headline) plus MB/s.
- **`compute_us_per_input_record`** — per-record compute time (microseconds) derived from `streamling_elapsed_compute_milliseconds_sum`. It excludes process startup and Kafka I/O wait, making it the most noise-resistant regression signal.

Pass `--out-dir <dir>` to also write a `<scenario>.json` result file per scenario.

### Baselines

Baselines are committed JSON files, one per scenario, under `bench/baselines/<runner_label>/<scenario>.json`. A run compares its median against the matching baseline and flags any metric that moved past `--regression-threshold` (default `0.10`, i.e. 10%).

Absolute throughput is machine-specific, so baselines are keyed by a **runner label** (`BENCH_RUNNER_LABEL`, defaults to `local`) — only compare runs from the same machine. If no baseline exists yet, the run just prints its numbers. To (re)seed the local baseline from a fresh run:

```bash
# Writes bench/baselines/local/<scenario>.json for every scenario.
just bench-update-baseline

# Or a single scenario.
just bench-update-baseline --scenario avro_cdc_projection
```

Commit the generated files to make them the reference for future local runs.

### In CI

The `streamling-bench.yml` workflow runs the same benchmark manually on a fixed runner (`blacksmith-8vcpu`) so its numbers are comparable across releases:

```bash
gh workflow run streamling-bench.yml --ref main
```

It writes the comparison to the job summary and uploads the results JSON as an artifact. To update the CI baseline, download that artifact and commit its files to `bench/baselines/blacksmith-8vcpu/`.

## Telemetry and Metrics

Streamling uses with Datafusion metrics system to record the metrics and has OpenTelemetry integration to export it to metrics-backend.

### Configuration

Telemetry is configured through the application configuration:

```yaml
open_telemetry_metrics:
  ingestion_endpoint: "http://localhost:4318/v1/metrics" # OTLP endpoint
  endpoint_protocol: "http/protobuf" # Protocol: http/json, http/protobuf, or grpc
  batch_interval_secs: 30 # How often to export metrics
  global_tags: "environment:production,image_tag:v1.0.0" # Global tags for all metrics
```

By default, service name is set to `streamling` and `service.instance.id` is set to `application_id`.

For Kubernetes deployments, the agent injects `POD_NAME` from `metadata.name`. Streamling adds it to the OTLP resource as `k8s.pod.name` for both cumulative and delta metrics, while `service.instance.id` remains the application ID. Compute `rate` or `increase` per pod before summing across replicas; do not aggregate cumulative counters before computing their rate.

Environment variables can also be used:

- `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT`: Override the ingestion endpoint
- `OTEL_EXPORTER_OTLP_PROTOCOL`: Override the protocol
- `STREAMLING__OPEN_TELEMETRY_METRICS__GLOBAL_TAGS`: Set global tags

### Supported Components and Metrics

The following table shows all supported components and the metrics they emit:

| Component                  | Tags/Labels | Metric Name           | Metric Type | Description                                              |
| -------------------------- | ----------- | --------------------- | ----------- | -------------------------------------------------------- |
| **Kafka Source**           | `topic`     | `output_rows`         | Counter     | Total number of rows consumed from Kafka topics          |
|                            |             | `output_rows_rate`    | Gauge       | Current rate of rows being consumed per time window      |
|                            |             | `output_rows_latency` | Histogram   | Time taken to process Kafka message batches (ms)         |
| **HTTP Handler Transform** |             | `output_rows`         | Counter     | Total number of rows processed by HTTP handlers          |
|                            |             | `output_rows_rate`    | Gauge       | Current rate of rows being processed per time window     |
|                            |             | `output_rows_latency` | Histogram   | Time taken for HTTP request/response cycles (ms)         |
| **Blackhole Sink**         |             | `output_rows`         | Counter     | Total number of rows discarded                           |
|                            |             | `output_rows_rate`    | Gauge       | Current rate of rows being discarded per time window     |
|                            |             | `output_rows_latency` | Histogram   | Time taken to process and discard batches (ms)           |
| **Table Transform**        |             | `table_live_rows`     | Gauge       | Rows currently stored in the table                       |
|                            |             | `table_memory_bytes`  | Gauge       | Bytes held by the table's chunks and key index           |
|                            |             | `table_versions`      | Gauge       | History entries kept for positioned reads                |
|                            |             | `table_retired_bytes` | Gauge       | Bytes of dropped chunks that earlier versions still read |

**Note**

All metrics include the following standard tags for filtering and aggregation:

- `id`: The key of the structs inside of `sources|transforms|sinks` in the pipeline-config
- `topology_node_type`: The topology type ("source", "transform", or "sink")
- `operator_type`: The specific implementation (e.g., "kafka", "sql", "webhook")
- Component-specific tags (e.g., `topic` for Kafka sources)

#### Per-node labels (`telemetry.labels`)

Every source, transform, and sink accepts an optional `telemetry.labels` map. Each key/value attaches as an additional Prometheus label dimension on every metric the node emits:

```yaml
sources:
  raw_events:
    type: kafka
    topic: app.events
    telemetry:
      labels:
        tier: critical
        dataset: app.events
        team: platform
```

Query: `streamling_output_rows_total{dataset="app.events",tier="critical"}`.

**Constraints (validated at pipeline load):**

- Up to 20 labels per node.
- Keys match Prometheus label-name grammar (`^[a-zA-Z_][a-zA-Z0-9_]*$`) and cannot start with `__`.
- Keys cannot shadow built-in tags (`id`, `topology_node_type`, `operator_type`, `service_instance_id`) or the per-type identity tag for the node's kind (`topic` and `partition` on Kafka sources, `topic` on Kafka sinks, `table` on ClickHouse/Postgres, `url` on webhooks, `type` on plugins, `language` on script transforms; hybrid sources reserve `table`, `topic` and `partition`).
- Values up to 256 bytes; control characters (newline, null, etc.) are rejected to protect Prometheus text-format output. Tab is allowed.

**Precedence with plugin-declared labels:** plugins can return their own identity labels via `PluginResult::labels`. When a plugin-declared key collides with a YAML-declared key on the same node, the plugin value wins and a WARN log names the colliding key and both values (plugins are authoritative about their own identity, but the WARN surfaces misconfigurations rather than hiding them).

**Hybrid sources:** `telemetry.labels` on a hybrid source automatically propagate to both the bounded and unbounded phase-child metric series.

#### Metric Temporality

Streamling exports two variants of the `output_rows` metric with different temporality semantics:

- **`output_rows_total`** (Cumulative): Reports the cumulative total of rows since process start. Use this for rate calculations in Prometheus/Grafana with functions like `rate()` and `increase()`.

- **`output_rows_delta`** (Delta): Reports incremental rows since the last export interval. Use this for billing and aggregation use cases in time-series databases like ClickHouse, where you can simply `SUM()` the values without worrying about resets or lag compensation.

`input_rows` has the same pair: **`input_rows_total`** (Cumulative) and **`input_rows_delta`** (Delta). Both count the rows entering a node:

- Source: the rows the source pulls in, before its `filter:`. A ClickHouse source pushes its filter into the query, so it counts only the rows ClickHouse returns, before the source deduplicates them by version. A Parquet file source skips the row groups that a pushed-down filter rules out, so it does not count their rows. A hybrid source counts the rows of its bounded and unbounded phases on the hybrid node itself.
- Transform: the `output_rows` of its upstream nodes, which is what it receives.
- Sink: the rows it receives, before primary-key deduplication.

A source's `output_rows` counts the rows it emits after its `filter:`, so `input_rows` minus `output_rows` is what the filter dropped.

Filter on `topology_node_type` when you sum them, because a row counts once on every node it enters.

Byte metrics (Delta):

- **`input_bytes_delta`** on sources: the bytes the source reads, whatever columns the pipeline selects and whatever its `filter:`:
  - Kafka: the payload bytes of each consumed message.
  - ClickHouse: the HTTP response body of each emitted page; a page re-read after an overflow counts once.
  - File: each file's full size when the source opens it, even when Parquet row-group pruning or a record limit reads less of it. A file re-read after a stop or restart counts again, as its rows do.
  - Plugin: the Arrow size of the plugin's batches (see below), because a plugin exposes no wire bytes.
  - Hybrid: its Kafka and ClickHouse phases report on the hybrid node itself.
- **`output_bytes_delta`** on sinks: the Arrow size of the rows each sink wrote, after primary-key deduplication.

A sink counts `output_rows` and `output_bytes_delta` only after the destination confirms the write: a committed ClickHouse or Postgres write, an HTTP delivery, a Kafka broker ack (`acks=all`), or a plugin's successful `process_batch`. When only part of a batch lands (skipped HTTP deliveries, failed Kafka messages), the sink counts the delivered rows and the same share of the batch's bytes.

An Arrow size is the size the rows would have if copied into fresh Arrow arrays of the same types. A slice counts only its own rows at every nesting level. Dictionary and run-end encoded columns count their decoded values.

### Adding Telemetry to Custom Operators

#### For Execution Plans (Sources and Transforms)

Wrap your execution plan with `TelemetryExec`. See `kafka.rs`, `external_handlers.rs` for inspiration.

#### For Sinks

Wrap your sink with `TelemetryDataSink`. See `blackhole.rs` for inspiration.

### Troubleshooting

If metrics are not appearing:

1. **Check Configuration**: Ensure the OTLP endpoint is reachable and configured correctly
2. **Verify Protocol**: Make sure the endpoint supports the configured protocol
3. **Review Logs**: Look for telemetry initialization errors in the application logs
4. **Test Connectivity**: Verify network connectivity to the metrics endpoint

The telemetry system will log warnings if initialization fails, but the application will continue running without metrics export.
