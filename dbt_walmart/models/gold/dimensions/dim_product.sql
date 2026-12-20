select
    p.product_key,
    p.product_id,
    p.sku,
    p.product_name,
    p.brand,
    p.category_code,
    m.category_name,
    m.department,
    p.list_price,
    p.unit_cost,
    p.is_active,
    {{ effective_start('p.product_id') }} as valid_from,
    p.observed_from,
    p.valid_to,
    p.valid_to is null as is_current
from {{ ref('int_product_versions') }} p
left join {{ ref('stg_category_map') }} m on p.category_code = m.category_code
