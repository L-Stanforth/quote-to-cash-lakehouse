-- Grain: one row per opportunity per stage entered.
-- Built from int_opportunity__stage_history, with the account and rep taken from the
-- opportunity's current state.
WITH stages AS (
    SELECT
        opportunity_id,
        stage_name,
        stage_number,
        stage_entered_at,
        stage_exited_at,
        days_in_stage,
        is_current_stage
    FROM {{ ref('int_opportunity__stage_history') }}
),

opportunities AS (
    SELECT
        opportunity_id,
        account_id,
        owner_id
    FROM {{ ref('int_opportunity__current') }}
)

SELECT
    {{ dbt_utils.generate_surrogate_key(['stages.opportunity_id', 'stages.stage_number']) }}
        AS opportunity_stage_sk,
    COALESCE(dim_account.account_sk, '-1') AS account_sk,
    COALESCE(dim_sales_rep.sales_rep_sk, '-1') AS sales_rep_sk,
    {{ date_key('stages.stage_entered_at') }} AS stage_entered_date_key,
    stages.opportunity_id,
    stages.stage_name,
    stages.stage_number,
    stages.stage_entered_at,
    stages.stage_exited_at,
    stages.days_in_stage,
    stages.is_current_stage
FROM stages
LEFT JOIN opportunities
    ON stages.opportunity_id = opportunities.opportunity_id
LEFT JOIN {{ ref('dim_account') }} AS dim_account
    ON opportunities.account_id = dim_account.account_id
LEFT JOIN {{ ref('dim_sales_rep') }} AS dim_sales_rep
    ON opportunities.owner_id = dim_sales_rep.systemuser_id
