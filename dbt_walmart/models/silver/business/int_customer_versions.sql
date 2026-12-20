-- Closed versions retain their original values. The live version must match Silver.
select
    h.dbt_scd_id as customer_key,
    h.customer_id,
    h.created_at,
    h.dbt_valid_from as observed_from,
    h.dbt_valid_to as valid_to,
    trim(h.city) as city,
    upper(trim(h.state_code)) as state_code,
    h.home_store_id,
    h.is_member,
    h.is_active
from {{ ref('snap_customers') }} h
where h.dbt_valid_to is not null

union all

select
    h.dbt_scd_id,
    c.customer_id,
    c.created_at,
    h.dbt_valid_from,
    h.dbt_valid_to,
    c.city,
    c.state_code,
    c.home_store_id,
    c.is_member,
    c.is_active
from {{ ref('stg_customers') }} c
join {{ ref('snap_customers') }} h
    on c.customer_id = h.customer_id
   and c.updated_at = h.dbt_valid_from
   and h.dbt_valid_to is null
