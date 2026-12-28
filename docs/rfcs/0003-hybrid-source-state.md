# Hybrid Source State

Status: Accepted

> **Formal spec:** [`hybrid-source-state.allium`](./hybrid-source-state.allium) — the authoritative behavioural specification for the hybrid source's phase state machine and restore protocol. This document is a short summary; where they diverge, the Allium spec is canonical.

## What the spec covers

A hybrid source runs an ordered sequence of bounded phases and then one unbounded phase. The spec covers:

- The bounded-then-unbounded phase progression.
- The three independent kinds of persisted state (hybrid phase, bounded resume cursor, unbounded partition offsets) and their independence on recovery.
- The restore protocol that disambiguates missing hybrid state between FM1, FM6, and a true first run: recover to unbounded if offsets are complete, else the highest-indexed bounded phase with persisted state, else phase 0.
- The state-key uniqueness contract that makes per-phase recovery meaningful.
- The WARN / ERROR logging obligations on the read and write paths.

It includes seven failure modes with production forensics and the invariants that hold across them.

The general checkpoint protocol is out of scope here; see [RFC 0001](./0001-checkpointing.md).
