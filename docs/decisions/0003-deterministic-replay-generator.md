# 0003: Generate data by deterministic replay, not persisted state

**Status:** accepted · **Date:** 20/12/2026

## Context

The generator has to produce a full year of history, and also behave like a source system that emits one new batch a day. Later, Dagster will ask it for a single day's partition, and rerunning that day must give exactly the same rows (idempotency).

A simulated day depends on everything before it: which opportunities are open, which quotes exist, what each product costs today.

## Options

1. **Persist simulation state** (for example a JSON or DuckDB file) after each day and load it before the next. Fast for single days, but the state file becomes a second source of truth. A rerun of an old day would need the state as it was *then*, so I'd need to version it.
2. **Deterministic replay.** Seed one RNG from `--seed`, always simulate from `--start`, and only write partitions on or after `--write-from`. Days before that are computed in memory and thrown away.

## Decision

Option 2. A year of simulation runs in seconds, so replaying from the start is cheap and removes a whole class of bugs. Two rules make it work:

- No hidden randomness: a dedicated `random.Random(seed)`, a seeded Faker instance, UUIDs built from the RNG, and no wall-clock time. `_loaded_at` is derived from the load date (see `q2c.ingest.bronze`).
- No lookahead: a day's output must not depend on how many days were requested, so generating 10 days and then 30 gives identical first 10 partitions. Tests check both rules.

Dirty-mode issues come from a separate RNG stream, so turning `--dirty` on doesn't change the underlying clean data.

## Consequences

- Any day can be regenerated on its own and will match byte for byte in content, which is what an idempotent pipeline needs.
- Cost grows with the length of history. That's fine at this size. At real scale I'd switch to option 1, with state snapshots stored per day.
- The bronze writer replaces a partition rather than appending, so a rerun can't create duplicates even if something upstream did change.
