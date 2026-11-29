select
    row_number() over (order by primary_country) as country_key,
    primary_country
from (
    select distinct primary_country
    from {{ ref('stg_netflix_titles') }}
)
