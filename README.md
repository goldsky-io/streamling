# Streamling

**Stream processing without the cluster.**

Process live events and [backfill historical data](docs/reference.md#hybrid-source) with one binary. Streamling runs on a single node and powers thousands of production pipelines on [Goldsky Turbo](https://goldsky.com/products/turbo-pipelines).

In Goldsky’s [Kafka projection benchmark](#benchmarks), Streamling processed **120,000 records per second using 236 MB of memory**.

Install with Node.js 18+ and npm, then [try the local demo](#quick-start).

```bash
npm install -g @streamling/cli
```

[Supported platforms and npx](npm/cli/README.md) · [Standalone binaries](https://github.com/goldsky-io/streamling/releases/latest) · [Build from source](docs/reference.md#development-setup)

## How it works

<a name="kafka-source"></a>

Connect sources to destinations in YAML. Send events directly or transform them with TypeScript, HTTP services, SQL, or [Rust plugins](#plugins-and-extensibility). Under the hood, Streamling uses Rust, Apache Arrow, and DataFusion to process events in batches.

One [Kafka source](docs/reference.md#kafka-source) can send every payment to ClickHouse and alert support in Slack only when a high-risk payment fails.

```mermaid
flowchart LR
    accTitle: Routing payment events
    accDescr: ClickHouse receives every payment. Only high-risk failures trigger a Slack notification.
    K["Kafka payments"] ---->|All events| C[("ClickHouse")]
    K --> F["Filter high-risk<br/>failures"] --> T["Format alert<br/>in TypeScript"] --> S["Slack webhook"]
```

Streamling commits Kafka offsets after both destinations confirm their writes. [Checkpointing provides at-least-once delivery](docs/reference.md#checkpointing), so a restart can replay events.

## Benchmarks

In [Goldsky’s Kafka tests](https://github.com/goldsky-io/streamling-comparison-benchmarks/blob/09894bd2666c92bc9f8897d5de7eb2ca45e38220/RESULTS.md), Streamling processed **nearly 3× as many records per second as Bento** and **21–23% more than Flink**. Bento used the least memory. Streamling used about 96% less memory than Flink.

| Workload | Streamling 0.4.0 | Apache Flink 2.2 | Bento |
| --- | ---: | ---: | ---: |
| Kafka projection | **120,000 records/s**<br>236 MB | 99,000 records/s<br>5.84 GB | 42,000 records/s<br>99 MB |
| Kafka filter | **122,000 records/s**<br>246 MB | 99,000 records/s<br>5.77 GB | 41,000 records/s<br>79 MB |
| S3 → ClickHouse Cloud | **295,000 rows/s**<br>5.17 GB | 265,000 rows/s<br>12.7 GB | 122,000 rows/s<br>70 GB peak |

All runs had a 3-vCPU limit. Streamling and Flink used parallelism 4.

- **Kafka** measured Avro input throughput with a 13 GB memory limit and output discarded. Streamling and Flink used SQL. Bento 1.18.1 used Bloblang.
- **ClickHouse** measured writes during a 3.2 billion-row GeoParquet backfill. [Bento’s custom 1.19.0 build](https://github.com/goldsky-io/streamling-comparison-benchmarks/blob/09894bd2666c92bc9f8897d5de7eb2ca45e38220/bento/README.md#custom-docker-image) needed a larger node with a 110 GB memory limit to decode whole files. Streamling and Flink each had a 13 GB limit.

## Quick start

Filter four transactions from a CSV file without any external services. Use Streamling 0.6.0 or later, or follow the [older CLI instructions](docs/reference.md#quick-start-with-an-older-cli).

```bash
streamling init my-demo
cd my-demo
streamling pipeline.yaml --validate
streamling pipeline.yaml
```

You’ll see amounts **1500** and **2500**. Change `amount > 1000` to `amount > 2000` in `pipeline.yaml` and rerun. Only **2500** remains.

The demo keeps checkpoints in memory so you can replay the CSV. Use [durable state](docs/reference.md#state-backends) to resume after a restart. To save the results, [replace the print sink with Postgres](docs/reference.md#postgres-sink).

## When to use Streamling

- **[Keep analytics off your checkout database](https://www.streamling.dev/tutorials/product-analytics-with-postgres-cdc-and-clickhouse).** Use the Postgres change data capture plugin to stream orders and refunds into ClickHouse for revenue dashboards.
- **[Alert support when payments fail](https://www.streamling.dev/tutorials/getting-slack-notifications-from-kafka-events).** Filter Kafka events by risk score and send the payment details to Slack.
- **[Find out who changed an AWS resource](https://www.streamling.dev/tutorials/building-a-custom-source-plugin-aws-cloudtrail-events).** Use the CloudTrail plugin to keep a searchable history of API calls in Postgres.

<a name="plugin-system"></a>

## Plugins and extensibility

Add a custom source, transform, or sink as a [Rust plugin](docs/reference.md#plugin-examples) without rebuilding Streamling.

Load a [local library](docs/reference.md#load-local-libraries) or run `streamling plugin add <package>` to [install from npm](docs/reference.md#install-plugins-from-npm) and lock the version and checksums. The native plugin manager works without Node.js.

## Documentation

[Pipeline reference](docs/reference.md) · [SQL functions](docs/sql-udfs.md) · [Contributing](CONTRIBUTING.md) · [streamling.dev](https://www.streamling.dev)
