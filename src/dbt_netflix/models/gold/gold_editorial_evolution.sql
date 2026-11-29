with base as (
    select
        f.added_year,
        f.content_type,
        f.duration_value,
        f.catalog_delay_years,
        c.primary_country
    from {{ ref('fact_titles') }} f
    join {{ ref('dim_country') }} c on c.country_key = f.country_key
    where f.added_year between 2015 and 2021
)

select
    added_year,
    content_type,
    count(*) as titles_count,
    round(100.0 * count(*) / sum(count(*)) over (partition by added_year), 1) as yearly_share_pct,
    round(avg(duration_value), 1) as avg_duration,
    round(median(catalog_delay_years), 1) as median_delay_years,
    count(distinct case when primary_country != 'Unknown' then primary_country end) as distinct_countries
from base
group by added_year, content_type
order by added_year, content_type
