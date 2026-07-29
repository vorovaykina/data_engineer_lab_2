{{ config(
    materialized='table',
    engine='ReplacingMergeTree()',
    order_by='(craft, name)'
) }}

SELECT 
    craft,
    name,
    now() as last_updated,
    COUNT(*) OVER (PARTITION BY craft) as total_on_craft,
    now() as model_created_at
FROM {{ source('clickhouse', 'parsed_people') }}
ORDER BY craft, name