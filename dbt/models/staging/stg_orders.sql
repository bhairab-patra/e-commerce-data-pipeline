-- STAGING: stg_orders
-- ─────────────────────────────────────────────────────────────────────────────
-- 1:1 mapping from the Gold zone table. Staging models NEVER join or transform —
-- they only alias columns to consistent naming conventions and cast types.
-- dbt docs auto-generates a data lineage graph from these source() references.

{{ config(
    materialized = 'view',
    tags         = ['staging', 'orders']
) }}

with source as (
    -- Source: PySpark gold layer table registered in Hive metastore
    select * from {{ source('gold_zone', 'order_line_items') }}
    where year  = year('{{ var("run_date") }}')
      and month = month('{{ var("run_date") }}')
      and day   = day('{{ var("run_date") }}')
),

renamed as (
    select
        order_id,
        customer_id,
        product_id,
        cast(item_qty    as integer)       as quantity,
        cast(item_price  as decimal(18,2)) as unit_price,
        cast(item_qty * item_price as decimal(18,2)) as line_total,
        order_status,
        customer_segment,
        placed_at                          as order_placed_at,
        silver_processed_ts

    from source
)

select * from renamed
