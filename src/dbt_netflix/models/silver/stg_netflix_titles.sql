with source as (
    select * from {{ source('bronze', 'netflix_titles') }}
),

repaired as (
    select
        trim(show_id) as show_id,
        trim(type) as content_type,
        trim(title) as title,
        nullif(trim(director), '') as director,
        nullif(trim("cast"), '') as cast_members,
        nullif(trim(country), '') as country_raw,
        try_strptime(trim(date_added), '%B %d, %Y')::date as added_date,
        cast(release_year as integer) as release_year,
        -- Fix 3 shifted rows where duration ("74 min", "84 min", "66 min") was stored in rating
        case
            when duration is null and rating like '%min%' then null
            else nullif(trim(rating), '')
        end as rating,
        case
            when duration is null and rating like '%min%' then trim(rating)
            else nullif(trim(duration), '')
        end as duration_raw,
        nullif(trim(listed_in), '') as genres_raw
    from source
),

enriched as (
    select
        show_id,
        content_type,
        title,
        coalesce(director, 'Unknown') as director,
        coalesce(nullif(trim(split_part(country_raw, ',', 1)), ''), 'Unknown') as primary_country,
        coalesce(nullif(trim(split_part(genres_raw, ',', 1)), ''), 'Unknown') as primary_genre,
        added_date,
        extract(year from added_date)::integer as added_year,
        release_year,
        case
            when added_date is not null then extract(year from added_date)::integer - release_year
            else null
        end as catalog_delay_years,
        coalesce(rating, 'Unrated') as rating,
        nullif(regexp_extract(duration_raw, '^(\d+)', 1), '')::integer as duration_value,
        case
            when lower(duration_raw) like '%min%' then 'min'
            when lower(duration_raw) like '%season%' then 'season'
            else null
        end as duration_unit
    from repaired
)

select *
from enriched
qualify row_number() over (partition by show_id order by added_date desc nulls last) = 1
