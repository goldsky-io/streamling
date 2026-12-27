# Docs

See the [Streamling reference](reference.md) for pipeline examples, connectors, and runtime configuration.
Learn how to [install plugins from npm](reference.md#install-plugins-from-npm) or [publish a Rust plugin](reference.md#building-plugins).

For behavior we want to preserve precisely, we track it in two forms:

- [**Allium specs**](https://juxt.github.io/allium/) — canonical, machine-checkable behavior
- **Markdown docs** — short human-readable explanations of the same behavior

## What is here

### RFCs

Design docs live in `rfcs/`, named `NNNN-slug.md`. Each has a status: `Draft`, `Accepted`, or `Rejected`. An RFC backed by a formal spec links to its `.allium` file, which sits in the same directory.

| RFC | Status | Formal spec | Covers |
|---|---|---|---|
| [0002: Batch accumulator](rfcs/0002-batch-accumulator.md) | Accepted | [`batch-accumulator.allium`](rfcs/batch-accumulator.allium) | Accumulation, flush triggers (size and time), marker preservation through splits, deduplication on split, exact-fill behavior, marker ordering, stream-completion drain, and the sink flush contract. |
| [0001: Checkpointing](rfcs/0001-checkpointing.md) | Accepted | [`checkpointing.allium`](rfcs/checkpointing.allium) | Epoch lifecycle, multi-source and multi-sink coordination, back pressure, timeout, failure modes, recovery, and the at-least-once guarantee. |
| [0005: CLI distribution via npm](rfcs/0005-npm-release-distribution.md) | Accepted | none | Distributing Streamling CLI releases on npm as `@streamling/cli` plus `@streamling/cli-<os>-<arch>` optional dependencies with a zero-dependency launcher and opt-in npm publishing. |
| [0003: Hybrid source state](rfcs/0003-hybrid-source-state.md) | Accepted | [`hybrid-source-state.allium`](rfcs/hybrid-source-state.allium) | The bounded-then-unbounded phase state machine, the three kinds of persisted state, the restore protocol, and seven failure modes. |
| [0004: Plugin management](rfcs/0004-plugin-management.md) | Accepted | none | Declaring plugins as npm packages (`streamling-plugins.yaml` + `streamling-plugins.lock`), fetched via a built-in Rust npm client and `streamling plugin` CLI. |

### Other docs

- [npm publishing and recovery](npm-publishing.md)
- `decimal-arbitrary-precision.md`
- `node-wait-measurement-model.md`
- `sql-udfs.md`

## How to keep this up to date

When behavior changes:

1. Update the relevant Allium spec.
2. Re-run validation with `allium check`.
3. Update the matching RFC so the narrative stays aligned.
4. If implementation and spec drift apart, use the **Allium distill** skill to capture the drift and refresh the spec from the code.
5. If there is disagreement, treat the **Allium spec as canonical**.

Keep docs short. They should explain the model, invariants, and edge cases without repeating the implementation line by line.

## How these specs were produced

These specs and docs were generated with LLM using the **Allium distill** skill after reading the checkpoint coordinator, broadcast channels, source and sink connectors, and batch accumulator code, then validated with `allium check`.

For Allium guidance and examples, see:

- <https://juxt.github.io/allium/>
