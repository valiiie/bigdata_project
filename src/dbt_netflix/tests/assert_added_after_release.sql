{{ config(severity='warn') }}

-- Monitor source anomaly: titles whose catalog added_year precedes release_year
select show_id, title, release_year, added_year
from {{ ref('stg_netflix_titles') }}
where added_year is not null and added_year < release_year
