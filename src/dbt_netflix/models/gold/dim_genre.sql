select
    row_number() over (order by primary_genre) as genre_key,
    primary_genre
from (
    select distinct primary_genre
    from {{ ref('stg_netflix_titles') }}
)
