-- Grain: one row per calendar day from date_spine_start to date_spine_end (dbt vars), plus an unknown member (-1).
-- Fiscal calendar: UK financial year, April to March. The year is named for the year it ends
-- in, so FY2025 runs from 1 April 2024 to 31 March 2025, and fiscal quarter 1 is April to June.
WITH spine AS (
    {{ dbt_utils.date_spine(
        datepart="day",
        start_date="CAST('" ~ var('date_spine_start') ~ "' AS DATE)",
        end_date="(CAST('" ~ var('date_spine_end') ~ "' AS DATE) + INTERVAL 1 DAY)"
    ) }}
),

days AS (
    SELECT CAST(date_day AS DATE) AS full_date
    FROM spine
),

calendar AS (
    SELECT
        CAST(STRFTIME(full_date, '%Y%m%d') AS INTEGER) AS date_key,
        full_date,
        DAYNAME(full_date) AS day_name,
        ISODOW(full_date) AS day_of_week,
        ISODOW(full_date) IN (6, 7) AS is_weekend,
        WEEKOFYEAR(full_date) AS iso_week,
        MONTH(full_date) AS month_number,
        MONTHNAME(full_date) AS month_name,
        QUARTER(full_date) AS calendar_quarter,
        YEAR(full_date) AS calendar_year,
        YEAR(full_date) + CASE WHEN MONTH(full_date) >= 4 THEN 1 ELSE 0 END AS fiscal_year,
        CASE
            WHEN MONTH(full_date) IN (4, 5, 6) THEN 1
            WHEN MONTH(full_date) IN (7, 8, 9) THEN 2
            WHEN MONTH(full_date) IN (10, 11, 12) THEN 3
            ELSE 4
        END AS fiscal_quarter
    FROM days
),

unknown_member AS (
    SELECT
        CAST(NULL AS DATE) AS full_date,
        'Unknown' AS day_name,
        CAST(NULL AS INTEGER) AS day_of_week,
        FALSE AS is_weekend,
        CAST(NULL AS INTEGER) AS iso_week,
        CAST(NULL AS INTEGER) AS month_number,
        'Unknown' AS month_name,
        CAST(NULL AS INTEGER) AS calendar_quarter,
        CAST(NULL AS INTEGER) AS calendar_year,
        CAST(NULL AS INTEGER) AS fiscal_year,
        CAST(NULL AS INTEGER) AS fiscal_quarter,
        -1 AS date_key
)

SELECT
    date_key,
    full_date,
    day_name,
    day_of_week,
    is_weekend,
    iso_week,
    month_number,
    month_name,
    calendar_quarter,
    calendar_year,
    fiscal_year,
    fiscal_quarter,
    'FY' || CAST(fiscal_year AS VARCHAR) AS fiscal_year_label
FROM calendar
UNION ALL
SELECT
    date_key,
    full_date,
    day_name,
    day_of_week,
    is_weekend,
    iso_week,
    month_number,
    month_name,
    calendar_quarter,
    calendar_year,
    fiscal_year,
    fiscal_quarter,
    'Unknown' AS fiscal_year_label
FROM unknown_member
