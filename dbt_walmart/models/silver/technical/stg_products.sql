{{ config(unique_key='product_id') }}

{{ changed_rows('products', 'product_id') }}

select
    product_id,
    upper(trim(sku)) as sku,
    trim(product_name) as product_name,
    trim(brand) as brand,
    upper(trim(category_code)) as category_code,
    cast(unit_price as decimal(10, 2)) as list_price,
    cast(unit_cost as decimal(10, 2)) as unit_cost,
    is_active,
    {{ audit_columns() }}
from changed
