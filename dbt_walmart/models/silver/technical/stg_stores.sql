{{ config(unique_key='store_id') }}

{{ changed_rows('stores', 'store_id') }}

select
    store_id,
    upper(trim(store_number)) as store_number,
    lower(trim(store_type)) as store_type,
    trim(city) as city,
    upper(trim(state_code)) as state_code,
    trim(postal_code) as postal_code,
    trim(time_zone) as time_zone,
    is_active,
    {{ audit_columns() }}
from changed
