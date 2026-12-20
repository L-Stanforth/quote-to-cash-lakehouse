"""Tests for the Dagster code location: structure, and a small end-to-end run."""

import os
import shutil
import subprocess
import sys
from collections import Counter
from pathlib import Path

import duckdb
import pytest
from dagster import AssetKey, BackfillPolicy, DefaultScheduleStatus

from q2c.ingest.schemas import SOURCE_SCHEMAS
from q2c.orchestration.assets import PIPELINE_START, WAREHOUSE_POOL, daily_partitions
from q2c.orchestration.definitions import defs

REPO_ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture(scope="module")
def asset_graph():
    return defs.get_repository_def().asset_graph


def test_assets_are_grouped_by_layer(asset_graph) -> None:
    groups = Counter(asset_graph.get(key).group_name for key in asset_graph.get_all_asset_keys())
    assert groups["bronze"] == len(SOURCE_SCHEMAS)
    assert {"staging", "intermediate", "snapshots", "marts"} <= set(groups)


def test_bronze_keys_feed_the_dbt_staging_models(asset_graph) -> None:
    """Bronze asset keys must match the dbt sources, or the lineage graph breaks in two."""
    for system, table in SOURCE_SCHEMAS:
        # dagster-dbt prefixes model keys with their schema.
        staging = AssetKey(["staging", f"stg_{system}__{table}"])
        assert AssetKey([system, table]) in asset_graph.get(staging).parent_keys


def test_every_asset_is_daily_partitioned_single_run_and_pooled(asset_graph) -> None:
    for key in asset_graph.get_all_asset_keys():
        assert asset_graph.get(key).partitions_def == daily_partitions, key
    for assets_def in defs.assets:
        assert assets_def.backfill_policy == BackfillPolicy.single_run(), assets_def.op.name
        assert assets_def.op.pool == WAREHOUSE_POOL, assets_def.op.name


def test_dbt_tests_become_asset_checks(asset_graph) -> None:
    import json

    from q2c.orchestration.assets import dbt_project

    manifest = json.loads(dbt_project.manifest_path.read_text())
    tests = [node for node in manifest["nodes"].values() if node["resource_type"] == "test"]
    attached = [node for node in tests if node.get("attached_node")]
    checks = len(list(asset_graph.asset_check_keys))
    # Every test attached to a model is a check. dagster-dbt also maps singular tests that
    # depend on a single model, so the total can be a little higher, never above all tests.
    assert len(attached) <= checks <= len(tests)


def test_daily_job_and_schedule() -> None:
    repo = defs.get_repository_def()
    job = repo.get_job("daily_pipeline")
    assert job.partitions_def == daily_partitions
    schedule = repo.get_schedule_def("daily_pipeline_schedule")
    assert schedule.cron_schedule == "0 2 * * *"
    assert schedule.default_status == DefaultScheduleStatus.STOPPED


def test_missing_previous_day() -> None:
    from datetime import date

    from q2c.orchestration.assets import missing_previous_day

    assert missing_previous_day(PIPELINE_START, set()) is None
    assert missing_previous_day(date(2025, 1, 5), {"2025-01-04"}) is None
    assert missing_previous_day(date(2025, 1, 5), {"2025-01-03"}) == date(2025, 1, 4)


def test_partitions_start_on_pipeline_start() -> None:
    assert daily_partitions.get_first_partition_key() == PIPELINE_START.isoformat()


def _materialize(partition_args: list[str], env: dict[str, str]) -> subprocess.CompletedProcess:
    return subprocess.run(
        [
            sys.executable,
            "-m",
            "dagster",
            "asset",
            "materialize",
            "-m",
            "q2c.orchestration.definitions",
            "--select",
            "*",
            *partition_args,
        ],
        cwd=REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=600,
    )


def test_end_to_end_range_then_next_day(tmp_path) -> None:
    """Backfill a short range as one run, then process the next day like the schedule."""
    home = tmp_path / "dagster_home"
    home.mkdir()
    shutil.copy(REPO_ROOT / "dagster_home" / "dagster.yaml", home / "dagster.yaml")
    warehouse = tmp_path / "w.duckdb"
    env = {
        **os.environ,
        "Q2C_BRONZE_PATH": str(tmp_path / "bronze"),
        "Q2C_WAREHOUSE_PATH": str(warehouse),
        "DAGSTER_HOME": str(home),
    }

    backfill = _materialize(["--partition-range", "2025-01-01...2025-01-03"], env)
    assert backfill.returncode == 0, backfill.stdout[-3000:] + backfill.stderr[-3000:]
    assert "RUN_SUCCESS" in backfill.stdout + backfill.stderr

    next_day = _materialize(["--partition", "2025-01-04"], env)
    assert next_day.returncode == 0, next_day.stdout[-3000:] + next_day.stderr[-3000:]

    # Skipping 5 Jan must be refused, not silently leave a hole in the snapshots.
    skipped = _materialize(["--partition", "2025-01-06"], env)
    assert skipped.returncode != 0
    assert "hasn't been processed" in skipped.stdout + skipped.stderr

    with duckdb.connect(str(warehouse), read_only=True) as con:
        horizon = con.sql("SELECT data_as_of_date FROM intermediate.int_data__horizon").fetchall()
        # Deterministic for seed 42 (ADR 0003). 4 Jan 2025 is a Saturday and the generator
        # has no sales activity at weekends, so the horizon stays on Friday 3 Jan.
        assert str(horizon[0][0]) == "2025-01-03"
        assert con.sql("SELECT COUNT(*) FROM marts.dim_product").fetchall()[0][0] > 1
        assert con.sql("SELECT COUNT(*) FROM marts.fct_opportunity").fetchall()[0][0] > 0
