select
    s.show_id,
    c.country_key,
    g.genre_key,
    s.content_type,
    s.release_year,
    s.added_year,
    s.added_date,
    s.catalog_delay_years,
    s.duration_value,
    s.duration_unit
from {{ ref('stg_netflix_titles') }} s
left join {{ ref('dim_country') }} c on c.primary_country = s.primary_country
left join {{ ref('dim_genre') }} g on g.primary_genre = s.primary_genre
