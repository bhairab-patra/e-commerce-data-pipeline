-- MART: dim_product_catalog
-- Product dimension enriched with performance metrics.
-- Used by: search ranking, recommendation engine, seller dashboard.

{{ config(materialized='table', unique_key='product_id', tags=['product', 'dim']) }}

with products as (select * from {{ ref('stg_products') }}),

performance as (
    select
        product_id,
        sum(line_total)        as total_revenue_30d,
        sum(item_qty)          as units_sold_30d,
        count(distinct order_id) as order_count_30d,
        avg(item_price)        as avg_selling_price_30d
    from {{ ref('stg_orders') }}
    where order_placed_at >= dateadd(day, -30, current_date())
      and order_status not in ('cancelled', 'returned')
    group by product_id
)

select
    p.*,
    coalesce(perf.total_revenue_30d, 0)  as revenue_30d,
    coalesce(perf.units_sold_30d, 0)     as units_30d,
    coalesce(perf.order_count_30d, 0)    as orders_30d,
    perf.avg_selling_price_30d,
    rank() over (
        partition by p.category
        order by coalesce(perf.total_revenue_30d, 0) desc
    ) as revenue_rank_in_category,
    current_timestamp() as dbt_updated_at
from products p
left join performance perf using (product_id)
