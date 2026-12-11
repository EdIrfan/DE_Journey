WITH dedup AS(
    SELECT
        *,
        ROW_NUMBER() OVER(PARTITION BY id ORDER BY updateDate DESC) as dedup_id
    FROM
        {{ source('source','items') }}
)

SELECT 
    id,
    name,
    category,
    updateDate
FROM
    dedup
WHERE
    dedup_id = 1