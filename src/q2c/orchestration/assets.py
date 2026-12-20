"""Dagster software-defined assets for the whole pipeline.

Two asset definitions, both partitioned by day:

* ``bronze_generator``: a multi-asset producing the ten bronze tables. Its asset keys
  match the dbt sources (``["crm", "account"]`` and so on), so Dagster links bronze to
  the dbt models automatically and shows one lineage graph from generator to marts.
* ``warehouse_dbt_assets``: every dbt model, snapshot and seed. dbt tests become
  Dagster asset checks.

Both use ``BackfillPolicy.single_run()``, so a backfill of many days runs as one Dagster
run over a partition range rather than hundreds of runs. For a range, I replay the
daily snapshots for all but the last day with ``q2c-backfill`` (fast, one dbt parse),
then run a full ``dbt build`` as at the last day through dagster-dbt, so every model
and test reports back to Dagster. For a single day, it's just that final build.

Snapshots must run in date order, so the dbt asset refuses to start unless the day
before its first day has already been processed (see ``require_previous_day``).
"""

# No `from __future__ import annotations` here: Dagster inspects the real type of the
# `context` parameter at import time, and string annotations break that check.
import os
import subprocess
import sys
from collections.abc import Iterator, Mapping
from datetime import date, timedelta
from pathlib import Path
from typing import Any

from dagster import (
    AssetExecutionContext,
    AssetKey,
    AssetSpec,
    BackfillPolicy,
    DailyPartitionsDefinition,
    Failure,
    MaterializeResult,
    multi_asset,
)
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, DbtProject, dbt_assets

from q2c.generator import generate
from q2c.ingest.schemas import SOURCE_SCHEMAS
from q2c.orchestration.backfill import as_of_vars, pin_data_paths

# The simulation's day one. The generator always replays from here (ADR 0003).
PIPELINE_START = date(2025, 1, 1)

# DuckDB allows one writer at a time, so every asset that writes to bronze or the
# warehouse shares this pool. dagster_home/dagster.yaml limits the pool to 1. Bronze
# generation is in it too: it never opens DuckDB, but it rewrites the Parquet files a
# concurrent dbt run would be reading.
WAREHOUSE_POOL = "duckdb_warehouse"

daily_partitions = DailyPartitionsDefinition(start_date=PIPELINE_START.isoformat())

_REPO_ROOT = Path(__file__).resolve().parents[3]
_PATHS = pin_data_paths(_REPO_ROOT)

dbt_project = DbtProject(
    project_dir=_REPO_ROOT / "transform", profiles_dir=_REPO_ROOT / "transform"
)
# Under `dagster dev` this re-parses the project on start-up. Elsewhere (tests, CI) I
# make sure a manifest exists, because @dbt_assets reads it at import time.
dbt_project.prepare_if_dev()
if not dbt_project.manifest_path.exists():
    dbt_project.preparer.prepare(dbt_project)


# The asset whose partitions record which days have been snapshotted.
SNAPSHOT_MARKER = AssetKey(["snapshots", "snp_cpq__price_list_item"])


def missing_previous_day(first: date, processed: set[str]) -> date | None:
    """Return the day before ``first`` if it hasn't been processed yet, else None.

    A snapshot only sees the data as at the day it runs (ADR 0002), so skipping a day
    loses any version that changed on it. Day one has no previous day to wait for.
    """
    if first <= PIPELINE_START:
        return None
    previous = first - timedelta(days=1)
    return None if previous.isoformat() in processed else previous


def seed() -> int:
    """Random seed for the generator (env ``Q2C_SEED``, default 42)."""
    return int(os.environ.get("Q2C_SEED", "42"))


def partition_dates(context: AssetExecutionContext) -> tuple[date, date]:
    """First and last day (inclusive) covered by this run's partition or range."""
    window = context.partition_time_window
    return window.start.date(), (window.end - timedelta(days=1)).date()


# ----------------------------------------------------------------------------- bronze

BRONZE_SPECS = [
    AssetSpec(
        key=AssetKey([system, table]),
        group_name="bronze",
        description=f"Bronze {system}.{table}: one Parquet partition per load date.",
        kinds={"parquet", "python"},
    )
    for system, table in SOURCE_SCHEMAS
]


@multi_asset(
    name="bronze_generator",
    specs=BRONZE_SPECS,
    partitions_def=daily_partitions,
    backfill_policy=BackfillPolicy.single_run(),
    pool=WAREHOUSE_POOL,
)
def bronze_generator(context: AssetExecutionContext) -> Iterator[MaterializeResult]:
    """Generate the bronze partitions for this run's day (or range of days)."""
    first, last = partition_dates(context)
    summary = generate(
        start=PIPELINE_START,
        days=(last - PIPELINE_START).days + 1,
        seed=seed(),
        output=_PATHS["Q2C_BRONZE_PATH"],
        write_from=first,
    )
    context.log.info(
        "Wrote %d rows across %d partitions (%s to %s)",
        summary.total_rows,
        summary.partitions_written,
        first,
        last,
    )
    for system, table in SOURCE_SCHEMAS:
        yield MaterializeResult(
            asset_key=AssetKey([system, table]),
            metadata={"rows_written": summary.rows_written[f"{system}.{table}"]},
        )


# -------------------------------------------------------------------------------- dbt


class LayeredDbtTranslator(DagsterDbtTranslator):
    """Groups dbt assets by medallion layer (staging, intermediate, snapshots, marts)."""

    def get_group_name(self, dbt_resource_props: Mapping[str, Any]) -> str | None:
        if dbt_resource_props["resource_type"] == "snapshot":
            return "snapshots"
        fqn = dbt_resource_props.get("fqn", [])
        # fqn looks like ["q2c", "staging", "crm", "stg_crm__account"].
        return fqn[1] if len(fqn) > 2 else super().get_group_name(dbt_resource_props)


def replay_snapshots(first: date, last: date) -> None:
    """Take the daily snapshots from ``first`` to ``last`` in a separate process.

    I run this in its own process so its DuckDB connection is fully closed before the
    dagster-dbt build opens the warehouse. DuckDB allows one writer process at a time.
    """
    subprocess.run(
        [
            sys.executable,
            "-m",
            "q2c.orchestration.backfill",
            "--start",
            first.isoformat(),
            "--end",
            last.isoformat(),
            "--skip-final-build",
        ],
        check=True,
        env=os.environ.copy(),
    )


@dbt_assets(
    manifest=dbt_project.manifest_path,
    project=dbt_project,
    partitions_def=daily_partitions,
    backfill_policy=BackfillPolicy.single_run(),
    dagster_dbt_translator=LayeredDbtTranslator(),
    pool=WAREHOUSE_POOL,
)
def warehouse_dbt_assets(context: AssetExecutionContext, dbt: DbtCliResource) -> Iterator[Any]:
    """Build the warehouse as at the last day of this run's partition range."""
    first, last = partition_dates(context)
    gap = missing_previous_day(first, context.instance.get_materialized_partitions(SNAPSHOT_MARKER))
    if gap is not None:
        raise Failure(
            description=(
                f"{gap} hasn't been processed, so snapshotting from {first} would leave a hole "
                "in the SCD2 history. Backfill the missing days as one range (it can end on "
                f"{last}) and the run will catch up in order."
            ),
            metadata={"missing_day": gap.isoformat(), "requested_first_day": first.isoformat()},
        )
    if first < last:
        context.log.info("Replaying snapshots %s to %s", first, last - timedelta(days=1))
        replay_snapshots(first, last - timedelta(days=1))
    yield from dbt.cli(["build", "--vars", as_of_vars(last)], context=context).stream()
