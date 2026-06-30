-- STAGING: stg_products
-- Current snapshot only (is_current = true from SCD2 silver table)

{{ config(materialized='view', tags=['staging', 'products']) }}

select
    product_id,
    sku,
    product_name,
    lower(trim(category))   as category,
    lower(trim(brand))      as brand,
    cast(price as decimal(18,2)) as current_price,
    stock_qty,
    seller_id,
    effective_from,
    effective_to,
    is_current
from {{ source('silver_zone', 'products') }}
where is_current = true
