# Running the project

Everything you need to generate the data, build the warehouse, run the pipeline in Dagster, open the dashboard and run the checks. The [README](../README.md) has the short version.

## Setup

You need [uv](https://docs.astral.sh/uv/) (`brew install uv` on a Mac). It installs Python 3.12 and every dependency, and everything runs natively on Apple Silicon.

```bash
uv sync
uv run dbt deps --project-dir transform --profiles-dir transform
```

### Settings

Every setting has a working default, so nothing needs configuring for a local run. To change one, export it in your shell. `.env.example` lists them all.

| Variable | Default | What it sets |
|---|---|---|
| `Q2C_BRONZE_PATH` | `data/bronze` | Where bronze Parquet is written and read. |
| `Q2C_WAREHOUSE_PATH` | `data/warehouse.duckdb` | The DuckDB warehouse file. |
| `Q2C_SEED` | `42` | The generator seed Dagster uses. |
| `DAGSTER_HOME` | none | Dagster's instance folder. Set it to the absolute path of `dagster_home/`, which holds the one-writer pool limit. |

Relative paths are resolved from the repo root, so commands work from any folder. If you'd rather keep your settings in a `.env` file, copy `.env.example` and load it into the shell with `set -a; source .env; set +a`. The code doesn't read `.env` itself, and `.env` is gitignored.

## Generate the bronze data

```bash
uv run q2c-generate --start 2025-01-01 --days 365 --seed 42
```

This writes a year of bronze Parquet to `data/bronze/` in a few seconds. The generator is deterministic, so the same `--start` and `--seed` always give the same files ([ADR 0003](decisions/0003-deterministic-replay-generator.md)).

```bash
# Add known data-quality issues, in a separate folder so the clean data stays intact.
uv run q2c-generate --start 2025-01-01 --days 365 --seed 42 --dirty --output data/bronze-dirty

# Regenerate one day (03/03/2025). The simulation replays from --start, but only the
# final day is written, because --days 62 ends on 03/03/2025.
uv run q2c-generate --start 2025-01-01 --days 62 --seed 42 --write-from 2025-03-03
```

Rerunning a day replaces its partition, so it never creates duplicates. Quotes start on 16/01/2025, so use at least 30 days if you want the quote models to have rows.

## Build the warehouse

```bash
uv run q2c-backfill --start 2025-01-01 --end 2025-12-31 --fresh
```

`q2c-backfill` is the lightweight path: no UI and no Dagster, and it's what CI uses. Use it rather than a plain `dbt build`. A dbt snapshot only records the data as it is on the day it runs ([ADR 0002](decisions/0002-snapshot-per-day-scd2.md)), so the backfill replays each day in turn, takes that day's snapshot, and then runs one full build and every test as at the last day. `--fresh` starts from an empty warehouse, so the snapshots start empty. The full year takes about four minutes.

The build happens in a copy under `data/build/`, which replaces `data/warehouse.duckdb` only if every test passes ([ADR 0013](decisions/0013-write-audit-publish.md)). If the build fails, the existing warehouse is untouched, even with `--fresh`.

A plain `dbt build` on an empty warehouse fails the two snapshot reconciliation tests, because there's no daily history yet. That's by design.

## Run the pipeline with Dagster

```bash
export DAGSTER_HOME="$PWD/dagster_home"
uv run dagster dev
```

Open the UI at http://localhost:3000. To backfill the history, launch a partition backfill from the UI, or run it from the terminal as one run:

```bash
DAGSTER_HOME="$PWD/dagster_home" uv run dagster asset materialize \
  -m q2c.orchestration.definitions --select '*' --partition-range 2025-01-01...2025-12-31
```

That takes about seven minutes. It generates the bronze data, replays the snapshots one day at a time, then runs the full build, with every dbt test showing as an asset check. The warehouse is published as a whole, so Dagster refuses to build only some of its models or to skip the checks. To rebuild one model while developing, run dbt directly.

The daily schedule (`daily_pipeline_schedule`, 02:00 UTC) ships switched off. Turn it on in the UI once the history is backfilled. Snapshots must be taken in date order, and the pipeline enforces it: if a night is missed or fails, the next run refuses to start and names the missing day. Backfill the gap as one range and it catches up. A day whose dbt tests failed counts as missed, because its build was never published.

DuckDB allows one writer at a time. Every asset that writes to bronze or the warehouse is in the `duckdb_warehouse` pool, which `dagster_home/dagster.yaml` limits to one run, so a scheduled run and a manual backfill can't write at once.

## Prove the tests catch bad data

```bash
uv run q2c-generate --start 2025-01-01 --days 365 --seed 42 --dirty --output data/bronze-dirty
Q2C_BRONZE_PATH=data/bronze-dirty Q2C_WAREHOUSE_PATH=data/warehouse-dirty.duckdb \
  uv run q2c-backfill --start 2025-01-01 --end 2025-12-31 --fresh
```

This build is meant to fail, on exactly four `not_null` tests: the foreign keys the generator blanked out. The README lists them. Nothing is published, and the rejected build is kept as `data/build/warehouse-dirty.duckdb`.

dbt skips everything downstream of a failed test. To see the later layers hold up on dirty data, build and test the rejected copy directly. The same four tests fail, and every intermediate and business-rule test passes:

```bash
export Q2C_BRONZE_PATH=data/bronze-dirty Q2C_WAREHOUSE_PATH=data/build/warehouse-dirty.duckdb
uv run dbt run --project-dir transform --profiles-dir transform
uv run dbt test --project-dir transform --profiles-dir transform
unset Q2C_BRONZE_PATH Q2C_WAREHOUSE_PATH
```

`pytest` runs a shorter version of this proof.

## Open the dashboard

```bash
uv run streamlit run dashboard/app.py
```

Then open http://localhost:8501. It needs a built warehouse. The server binds to localhost only, and if the warehouse is missing, locked or not yet built, the page says so. You can leave it open while the pipeline runs.

## Host the dashboard

The [live dashboard](https://quote-to-cash-lakehouse.streamlit.app) runs on [Streamlit Community Cloud](https://docs.streamlit.io/deploy/streamlit-community-cloud), which is free, from this repo's `main` branch. It reads `demo/warehouse.duckdb`, a small export of the gold tables, so nothing has to be built there. After a new full build, refresh the export and commit it:

```bash
uv run python tools/export_demo.py
```

To set it up from scratch, choose this repo and `main`, set the main file to `dashboard/app.py` and Python to 3.12, and add this line under **Advanced settings → Secrets**. It isn't secret, but Streamlit exposes it to the app as an environment variable:

```toml
Q2C_WAREHOUSE_PATH = "demo/warehouse.duckdb"
```

## Run the checks

```bash
uv run ruff check .
uv run ruff format --check .
uv run sqlfluff lint transform/models transform/tests transform/snapshots
uv run pytest
uv run q2c-backfill --start 2025-01-01 --end 2025-02-28 --fresh
DAGSTER_HOME="$PWD/dagster_home" uv run dagster definitions validate -m q2c.orchestration.definitions
```

These are the same steps CI runs on every push to `main` and every pull request (`.github/workflows/ci.yml`), after generating a 59-day dataset (`--days 59`), long enough for some quotes to use a superseded price. `pytest` takes about two minutes, because it includes a dirty-data build and a short end-to-end Dagster run in temporary folders.

## Common problems

| Symptom | Cause and fix |
|---|---|
| `Could not set lock on file` | If the file is `*.lock.duckdb`, another pipeline run is already building, so wait for it to finish. Otherwise something is writing to the warehouse directly, such as a `dbt build` or an open DuckDB session. |
| Snapshot reconciliation tests fail | The warehouse was built with a plain `dbt build`, not replayed day by day. Rebuild with `q2c-backfill --fresh`. |
| Dagster run fails with "hasn't been processed" | A day was skipped. Backfill from the missing day to the day you want as one range. |
| Quote models are empty | The dataset is shorter than about 16 days, before the first quote. Generate at least 30 days. |
