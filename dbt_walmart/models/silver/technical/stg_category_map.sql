{{ config(materialized='table') }}

-- Replace this tiny table so retired mappings disappear on a new release.
select
    upper(trim(category_code)) as category_code,
    trim(category_name) as category_name,
    trim(department) as department
from {{ source('bronze', 'category_map') }}
