{{ config(materialized='table') }}

select
    upper(trim(state_code)) as state_code,
    trim(state_name) as state_name,
    trim(region) as region
from {{ source('bronze', 'state_regions') }}
