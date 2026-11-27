SET TimeZone = 'UTC';

SELECT '1. Volume brut' AS audit, count(*) AS total_rows, count(DISTINCT show_id) AS distinct_ids
FROM read_csv(getvariable('bronze_path'), header=true, auto_detect=true);

SELECT '2. Valeurs nulles par colonne' AS audit,
       count(*) FILTER (WHERE director IS NULL)   AS null_director,
       count(*) FILTER (WHERE "cast" IS NULL)     AS null_cast,
       count(*) FILTER (WHERE country IS NULL)    AS null_country,
       count(*) FILTER (WHERE date_added IS NULL) AS null_date_added,
       count(*) FILTER (WHERE rating IS NULL)     AS null_rating,
       count(*) FILTER (WHERE duration IS NULL)   AS null_duration
FROM read_csv(getvariable('bronze_path'), header=true, auto_detect=true);

SELECT '3. Anomalie decalage rating/duration' AS audit, show_id, title, rating, duration
FROM read_csv(getvariable('bronze_path'), header=true, auto_detect=true)
WHERE duration IS NULL OR rating LIKE '%min%';

SELECT '4. Espaces parasites & dates incoherentes' AS audit,
       count(*) FILTER (WHERE date_added LIKE ' %' OR date_added LIKE '% ') AS dates_with_spaces,
       count(*) FILTER (WHERE year(try_strptime(trim(date_added), '%B %d, %Y')) < release_year) AS added_before_release
FROM read_csv(getvariable('bronze_path'), header=true, auto_detect=true);
