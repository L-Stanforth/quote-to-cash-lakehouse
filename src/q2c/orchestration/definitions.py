"""The Dagster code location: assets, the daily job, its schedule and resources.

Run the UI with ``uv run dagster dev`` (the module is set in pyproject.toml).
"""

# Safe to use here (unlike assets.py): nothing in this module has a Dagster-inspected
# `context` parameter.
from __future__ import annotations

from dagster import (
    AssetSelection,
    DefaultScheduleStatus,
    Definitions,
    build_schedule_from_partitioned_job,
    define_asset_job,
)
from dagster_dbt import DbtCliResource

from q2c.orchestration.assets import (
    bronze_generator,
    dbt_project,
    warehouse_dbt_assets,
)

daily_pipeline = define_asset_job(
    name="daily_pipeline",
    description="Generate the day's bronze batch, then build and test the warehouse.",
    selection=AssetSelection.all(),
)

# Runs each night for the previous day's partition. It starts switched off: turn it on in
# the UI once the history has been backfilled, because snapshots must run in order.
daily_schedule = build_schedule_from_partitioned_job(
    daily_pipeline,
    hour_of_day=2,
    minute_of_hour=0,
    default_status=DefaultScheduleStatus.STOPPED,
)

defs = Definitions(
    assets=[bronze_generator, warehouse_dbt_assets],
    jobs=[daily_pipeline],
    schedules=[daily_schedule],
    resources={"dbt": DbtCliResource(project_dir=dbt_project)},
)
