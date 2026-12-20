-- int_data__horizon must return exactly one row, or every model that cross joins it would
-- multiply its rows. Returns a row only if the count is wrong.
SELECT COUNT(*) AS row_count
FROM {{ ref('int_data__horizon') }}
HAVING COUNT(*) <> 1
