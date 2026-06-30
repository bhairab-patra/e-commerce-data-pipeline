-- STAGING: stg_customers

{{ config(materialized='view', tags=['staging', 'customers']) }}

select
    customer_id,
    email,
    lower(trim(customer_segment)) as customer_segment,
    country,
    city,
    cast(registered_at as timestamp) as registered_at,
    is_active
from {{ source('silver_zone', 'customers') }}
where is_current = true
