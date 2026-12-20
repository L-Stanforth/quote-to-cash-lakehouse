-- Grain: a single row. The data horizon is the latest modified_at in the data being built, and
-- it is the "today" for open deals (ADR 0008). It moves with as_of_date, so a replay of an old
-- day measures ages as they were then. I compute it once here so every model agrees.
SELECT
    CAST(MAX(modified_at) AS DATE) AS data_as_of_date,
    MAX(modified_at) AS data_as_of
FROM {{ ref('stg_crm__opportunity') }}
