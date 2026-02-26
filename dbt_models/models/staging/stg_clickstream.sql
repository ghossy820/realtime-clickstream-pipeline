{{ config(materialized='view') }}

WITH raw_data AS (
    SELECT * FROM {{ source('ecommerce_raw', 'clickstream') }}
)

SELECT
    user_id,
    session_id,
    toDateTime(event_time / 1000) AS event_timestamp,
    event_type,
    product_id,
    platform,
    processed_at
FROM raw_data