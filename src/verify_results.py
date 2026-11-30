import csv
import datetime
import os
import statistics
import subprocess
from collections import defaultdict
import duckdb

bucket = os.environ["LAB_BUCKET_NAME"]
local_raw = "/tmp/verify_netflix_raw.csv"

# 1. Téléchargement du fichier brut S3 pour recalcul 100% indépendant
subprocess.run(
    ["aws", "s3", "--profile", "default", "cp", f"s3://{bucket}/project/bronze/netflix_titles.csv", local_raw],
    check=True,
    stdout=subprocess.DEVNULL,
)

# 2. Recalcul indépendant en Python pur (stdlib uniquement)
groups = defaultdict(list)
seen_ids = set()

with open(local_raw, encoding="utf-8", newline="") as f:
    for row in csv.DictReader(f):
        show_id = row["show_id"].strip()
        if show_id in seen_ids:
            continue
        seen_ids.add(show_id)

        date_str = (row["date_added"] or "").strip()
        if not date_str:
            continue
        added_date = datetime.datetime.strptime(date_str, "%B %d, %Y").date()
        added_year = added_date.year
        if not (2015 <= added_year <= 2021):
            continue

        content_type = row["type"].strip()
        release_year = int(row["release_year"])
        rating = (row["rating"] or "").strip()
        duration = (row["duration"] or "").strip()
        if not duration and "min" in rating:
            duration = rating

        duration_val = int(duration.split()[0])
        country_first = (row["country"] or "").split(",")[0].strip() or "Unknown"
        groups[(added_year, content_type)].append((duration_val, added_year - release_year, country_first))

# 3. Lecture du résultat Gold produit par dbt sur S3
con = duckdb.connect()
gold_rows = con.execute(
    f"""
    SELECT added_year, content_type, titles_count, avg_duration, median_delay_years, distinct_countries
    FROM read_parquet('s3://{bucket}/project/gold/editorial_evolution.parquet')
    ORDER BY added_year, content_type
    """
).fetchall()

assert len(gold_rows) == len(groups), f"Row count mismatch: {len(gold_rows)} vs {len(groups)}"

# 4. Comparaison exacte ligne par ligne
print(f"{'Year':<6} {'Type':<9} {'GoldCnt':>8} {'PyCnt':>8} {'GoldDur':>8} {'PyDur':>8} {'Status':>8}")
for year, ctype, g_cnt, g_dur, g_med, g_ctry in gold_rows:
    vals = groups[(year, ctype)]
    py_cnt = len(vals)
    py_dur = round(sum(v[0] for v in vals) / py_cnt, 1)
    py_med = round(statistics.median(v[1] for v in vals), 1)
    py_ctry = len({v[2] for v in vals if v[2] != "Unknown"})

    assert g_cnt == py_cnt, f"Count mismatch for {year} {ctype}: {g_cnt} vs {py_cnt}"
    assert abs(g_dur - py_dur) <= 0.1, f"Avg duration mismatch for {year} {ctype}: {g_dur} vs {py_dur}"
    assert abs(g_med - py_med) <= 0.1, f"Median delay mismatch for {year} {ctype}: {g_med} vs {py_med}"
    assert g_ctry == py_ctry, f"Countries mismatch for {year} {ctype}: {g_ctry} vs {py_ctry}"
    print(f"{year:<6} {ctype:<9} {g_cnt:>8} {py_cnt:>8} {g_dur:>8.1f} {py_dur:>8.1f} {'OK':>8}")

os.remove(local_raw)
print("\nALL 14 INDEPENDENT VERIFICATION CHECKS PASSED (100% MATCH).")
