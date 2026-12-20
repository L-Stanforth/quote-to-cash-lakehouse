-- Grain: one row per opportunity per stage entered.
-- I keep only the versions where the stage changed (plus the first version), then use LEAD to
-- find when each stage ended. Versions are ordered by modified_at, so a late-arriving older
-- version still lands in the right place. Stages are assumed never to repeat (a deal doesn't
-- go back to an earlier stage). The generator guarantees that, and the uniqueness test on
-- (opportunity_id, stage_number) enforces it. The extra stage_number ordering is only a
-- deterministic tie-breaker.
WITH versions AS (
    SELECT
        opportunity_id,
        stage_name,
        stage_number,
        status,
        modified_at,
        LAG(stage_number) OVER (
            PARTITION BY opportunity_id
            ORDER BY modified_at ASC, _loaded_at ASC, stage_number ASC
        ) AS previous_stage_number
    FROM {{ ref('stg_crm__opportunity') }}
),

stage_changes AS (
    SELECT
        opportunity_id,
        stage_name,
        stage_number,
        modified_at AS stage_entered_at
    FROM versions
    WHERE
        previous_stage_number IS NULL
        OR previous_stage_number <> stage_number
),

with_exit AS (
    SELECT
        opportunity_id,
        stage_name,
        stage_number,
        stage_entered_at,
        LEAD(stage_entered_at) OVER (
            PARTITION BY opportunity_id
            ORDER BY stage_entered_at ASC, stage_number ASC
        ) AS stage_exited_at
    FROM stage_changes
),

current_deal AS (
    SELECT
        opportunity_id,
        status
    FROM {{ ref('int_opportunity__current') }}
)

SELECT
    with_exit.opportunity_id,
    with_exit.stage_name,
    with_exit.stage_number,
    with_exit.stage_entered_at,
    with_exit.stage_exited_at,
    -- A deal still in a stage has no exit. Open deals are measured up to the end of the data.
    -- Won and lost deals stay at Close for good, so that stage has no duration (0 days).
    DATE_DIFF(
        'day',
        with_exit.stage_entered_at,
        COALESCE(
            with_exit.stage_exited_at,
            CASE
                WHEN current_deal.status = 'Open' THEN data_horizon.data_as_of
                ELSE with_exit.stage_entered_at
            END
        )
    ) AS days_in_stage,
    with_exit.stage_exited_at IS NULL AS is_current_stage
FROM with_exit
LEFT JOIN current_deal
    ON with_exit.opportunity_id = current_deal.opportunity_id
CROSS JOIN {{ ref('int_data__horizon') }} AS data_horizon
