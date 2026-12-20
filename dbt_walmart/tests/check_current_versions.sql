-- A missing open dimension member can otherwise go unnoticed on a day without sales.
{% for dimension, source_name, key in [
    ('dim_customer', 'stg_customers', 'customer_id'),
    ('dim_product', 'stg_products', 'product_id')
] %}
    select '{{ dimension }}' as problem_table, coalesce(s.{{ key }}, d.{{ key }}) as missing_key
    from {{ ref(source_name) }} s
    full outer join (select * from {{ ref(dimension) }} where is_current) d
        on s.{{ key }} = d.{{ key }}
    where s.{{ key }} is null or d.{{ key }} is null or s.updated_at <> d.observed_from
    {% if not loop.last %} union all {% endif %}
{% endfor %}
