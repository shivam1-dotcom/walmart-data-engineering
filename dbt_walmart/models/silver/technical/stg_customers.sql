{{ config(unique_key='customer_id') }}

{{ changed_rows('customers', 'customer_id') }}

select
    customer_id,
    trim(first_name) as first_name,
    trim(last_name) as last_name,
    lower(trim(email)) as email,
    trim(city) as city,
    upper(trim(state_code)) as state_code,
    home_store_id,
    is_member,
    is_active,
    {{ audit_columns() }}
from changed
