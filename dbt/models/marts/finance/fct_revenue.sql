-- MART: fct_revenue
-- ─────────────────────────────────────────────────────────────────────────────
-- Fact table: daily revenue by product category and customer segment.
-- This is the PRIMARY table queried by:
--   - Finance dashboard (GMV, AOV, order count)
--   - Weekly business review reports
--   - Anomaly detection (revenue drop alerts)
--
-- Grain: one row per (date × category × customer_segment)

{{ config(
    materialized = 'table',
    partition_by = { 'field': 'order_date', 'data_type': 'date' },
    tags         = ['finance', 'revenue', 'daily']
) }}

with orders as (
    select * from {{ ref('stg_orders') }}
    where order_status not in ('cancelled', 'returned')  -- only confirmed revenue
),

products as (
    select product_id, category, brand
    from {{ ref('stg_products') }}
),

joined as (
    select
        cast(o.order_placed_at as date) as order_date,
        p.category                      as product_category,
        p.brand,
        o.customer_segment,
        o.order_id,
        o.customer_id,
        o.line_total
    from orders o
    left join products p using (product_id)
),

aggregated as (
    select
        order_date,
        product_category,
        brand,
        customer_segment,

        -- Revenue metrics
        sum(line_total)                        as gross_merchandise_value,
        count(distinct order_id)               as order_count,
        count(distinct customer_id)            as unique_buyers,
        sum(line_total) / count(distinct order_id) as avg_order_value,

        -- Running total (used for cumulative GMV trend)
        sum(sum(line_total)) over (
            partition by product_category
            order by order_date
            rows between unbounded preceding and current row
        ) as cumulative_gmv

    from joined
    group by order_date, product_category, brand, customer_segment
)

select
    *,
    current_timestamp() as dbt_updated_at
from aggregated
