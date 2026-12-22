# Architecture decision records

Each ADR records one meaningful choice: the context, the options I weighed, what I decided and what it costs. They're short on purpose, and they're written at the time of the decision, so an older one may describe the project as it stood then.

| ADR | Decision | In one line |
|---|---|---|
| [0001](0001-why-duckdb.md) | DuckDB as the local warehouse | An in-process columnar engine that reads Parquet in place, with a mature dbt adapter, so the whole stack runs on a laptop. |
| [0002](0002-snapshot-per-day-scd2.md) | SCD2 by snapshotting once per daily partition | A dbt snapshot only sees today's data, so history is built by replaying one snapshot per day. |
| [0003](0003-deterministic-replay-generator.md) | Deterministic replay generator | One seed and no saved state: any day can be regenerated exactly by replaying up to it. |
| [0004](0004-bronze-schema-contract.md) | A schema contract for bronze | Every batch is checked against an Arrow schema, with source-style column names, and empty days still write a schema-only file. |
| [0005](0005-opportunity-hidden-plan.md) | Each deal's outcome is planned when it's created | A hidden plan sets the targets and a state machine enforces the rules, so clean data passes every business rule. |
| [0006](0006-multi-currency-opportunities.md) | Transaction currency plus an exchange rate | Values are stored as quoted and converted to GBP with the rate fixed on the deal, so history doesn't move. |
| [0007](0007-staging-grain-and-fix-vs-flag.md) | Staging keeps every version; fix versus flag | One row per entity version with `is_latest`; repair what has one right answer, let tests flag the rest. |
| [0008](0008-data-horizon-and-schema-names.md) | The data horizon is "today"; plain schema names | Day counts use the latest data timestamp, not the wall clock, so rebuilds are reproducible; schemas are named plainly (`staging`, `marts`). |
| [0009](0009-gold-star-schema.md) | Gold star schema | Point-in-time joins to SCD2 dimensions, `-1` unknown members instead of NULL keys, and a replay runner to build history. |
| [0010](0010-dagster-orchestration.md) | Dagster daily-partitioned assets | Assets rather than tasks, single-run backfills, a one-writer pool, and a guard that refuses to skip a day. |
| [0011](0011-dashboard-metrics.md) | A tested metrics layer for the dashboard | Each metric defined once in SQL over the marts and unit-tested; the app only draws. |
| [0012](0012-azure-as-design-not-deployment.md) | Zero cost, with Azure as a documented design | The cloud version needs paid services, so it's designed and mapped but not deployed; the code stays ready for it. |
| [0013](0013-write-audit-publish.md) | Publish only when the build passes | Each run builds and tests a copy of the warehouse, then swaps it in, so a failed build never reaches the dashboard or the SCD2 history. |

## Adding one

Copy the shape of an existing ADR: a title starting with the next number, a status and date line (DD/MM/YYYY), then **Context**, **Options**, **Decision** and **Consequences**. An ADR that settles several small related choices can take them one at a time instead, as 0008 and 0009 do. If a later change alters a decision, add a dated addendum (as in 0004) or a new ADR that supersedes it, rather than rewriting history.
