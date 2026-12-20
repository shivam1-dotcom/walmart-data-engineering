select
    h.dbt_scd_id as product_key,
    h.product_id,
    h.created_at,
    h.dbt_valid_from as observed_from,
    h.dbt_valid_to as valid_to,
    upper(trim(h.sku)) as sku,
    trim(h.product_name) as product_name,
    trim(h.brand) as brand,
    upper(trim(h.category_code)) as category_code,
    h.unit_price as list_price,
    h.unit_cost,
    h.is_active
from {{ ref('snap_products') }} h
where h.dbt_valid_to is not null

union all

select
    h.dbt_scd_id,
    p.product_id,
    p.created_at,
    h.dbt_valid_from,
    h.dbt_valid_to,
    p.sku,
    p.product_name,
    p.brand,
    p.category_code,
    p.list_price,
    p.unit_cost,
    p.is_active
from {{ ref('stg_products') }} p
join {{ ref('snap_products') }} h
    on p.product_id = h.product_id
   and p.updated_at = h.dbt_valid_from
   and h.dbt_valid_to is null
