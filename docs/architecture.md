# Architecture

> Stub: I'll fill this out as each milestone lands.

## Data flow

```mermaid
flowchart LR
    subgraph Sources[Synthetic sources]
        CRM[CRM<br/>account, contact, systemuser, opportunity]
        CPQ[CPQ<br/>product, price_list, price_list_item,<br/>quote, quote_line, quote_approval]
    end
    CRM --> B[(Bronze<br/>Parquet, partitioned by load_date)]
    CPQ --> B
    B --> STG[Silver: stg_ models<br/>rename, cast, dedupe]
    STG --> INT[Silver: int_ models<br/>business logic]
    STG --> SNAP[dbt snapshots<br/>SCD2]
    INT --> MART[Gold: facts + dimensions]
    SNAP --> MART
    MART --> DASH[Streamlit]
```

## Layers

| Layer | Storage | Built by | Rules |
|---|---|---|---|
| Bronze | `data/bronze/<system>/<table>/load_date=YYYY-MM-DD/*.parquet` | generator | Append-only, never modified. Every row carries `_loaded_at` and `_batch_id`. |
| Silver | DuckDB (`data/warehouse.duckdb`) | dbt | One `stg_` model per source table; `int_` models for joins and business rules. |
| Gold | DuckDB | dbt | Star schema. `dim_product` and `dim_price` are SCD2. |

## Processing model

The pipeline runs as **daily partitions**. Each run processes bronze up to an `as_of_date` and then takes a dbt snapshot, so a backfill replays history one day at a time. See [ADR 0002](decisions/0002-snapshot-per-day-scd2.md).
