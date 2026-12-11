SELECT 
    *
FROM
    {{ ref('gold_items') }}



-- INSERT INTO {{source('source','items')}}
-- VALUES
-- (3,'item_new3','category3',current_timestamp())