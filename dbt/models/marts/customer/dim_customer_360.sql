-- MART: dim_customer_360
-- ─────────────────────────────────────────────────────────────────────────────
-- Slowly Changing Dimension (Type 2) — full customer profile.
-- Used by: personalisation engine, CRM, marketing segmentation.
--
-- Includes: lifetime value, purchase frequency, preferred category,
--           RFM score (Recency, Frequency, Monetary), churn risk flag.
--
-- Grain: one row per customer (current snapshot)

{{ config(
    materialized  = 'table',
    unique_key    = 'customer_id',
    tags          = ['customer', 'dim']
) }}

with customers as (
    select * from {{ ref('stg_customers') }}
),

order_history as (
    select
        customer_id,
        min(order_placed_at)                    as first_order_date,
        max(order_placed_at)                    as last_order_date,
        count(distinct order_id)                as lifetime_orders,
        sum(line_total)                         as lifetime_value,
        avg(line_total)                         as avg_order_value,
        datediff(current_date(), max(cast(order_placed_at as date))) as days_since_last_order
    from {{ ref('stg_orders') }}
    where order_status not in ('cancelled', 'returned')
    group by customer_id
),

preferred_category as (
    -- Most purchased category per customer
    select
        customer_id,
        product_category,
        row_number() over (
            partition by customer_id
            order by count(*) desc
        ) as rnk
    from {{ ref('stg_orders') }}
    left join {{ ref('stg_products') }} using (product_id)
    group by customer_id, product_category
),

rfm as (
    select
        customer_id,
        -- RFM quintile scoring (1=worst, 5=best)
        ntile(5) over (order by days_since_last_order asc)  as recency_score,
        ntile(5) over (order by lifetime_orders desc)        as frequency_score,
        ntile(5) over (order by lifetime_value desc)         as monetary_score
    from order_history
)

select
    c.customer_id,
    c.email,
    c.customer_segment,
    c.country,
    c.city,
    c.registered_at,

    -- Lifetime metrics
    oh.first_order_date,
    oh.last_order_date,
    oh.lifetime_orders,
    oh.lifetime_value,
    oh.avg_order_value,
    oh.days_since_last_order,

    -- Preferred behaviour
    pc.product_category as preferred_category,

    -- RFM
    rfm.recency_score,
    rfm.frequency_score,
    rfm.monetary_score,
    (rfm.recency_score + rfm.frequency_score + rfm.monetary_score) as rfm_total,

    -- Churn risk: last purchase > 90 days AND less than 3 orders
    case
        when oh.days_since_last_order > 90 and oh.lifetime_orders < 3 then true
        else false
    end as is_churn_risk,

    current_timestamp() as dbt_updated_at

from customers c
left join order_history   oh  on c.customer_id = oh.customer_id
left join preferred_category pc on c.customer_id = pc.customer_id and pc.rnk = 1
left join rfm              rfm on c.customer_id = rfm.customer_id
