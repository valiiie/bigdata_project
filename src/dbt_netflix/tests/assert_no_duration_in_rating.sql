-- Verify that the 3 shifted rows (rating containing 'min') have been repaired
select show_id, rating, duration_value
from {{ ref('stg_netflix_titles') }}
where rating like '%min%' or duration_value is null or duration_value <= 0
