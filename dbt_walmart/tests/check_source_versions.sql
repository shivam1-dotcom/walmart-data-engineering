{% for table_name, key in [
    ('stores', 'store_id'), ('customers', 'customer_id'), ('products', 'product_id'),
    ('orders', 'order_id'), ('order_items', 'order_item_id')
] %}
    select '{{ table_name }}' as source_table, coalesce(b.{{ key }}, s.{{ key }}) as problem_key
    from {{ source('bronze', table_name) }} b
    full outer join {{ ref('stg_' ~ table_name) }} s on b.{{ key }} = s.{{ key }}
    where b.{{ key }} is null or s.{{ key }} is null
       or s.updated_at is null or s.created_at is null
       or s.updated_at < s.created_at or b.updated_at <> s.updated_at
    {% if not loop.last %} union all {% endif %}
{% endfor %}
