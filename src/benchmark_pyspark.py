import os
import time
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window

t0 = time.perf_counter()
bucket = os.environ["LAB_BUCKET_NAME"]
endpoint = os.environ.get("AWS_ENDPOINT_URL") or f"https://{os.environ['AWS_S3_ENDPOINT']}"

spark = (
    SparkSession.builder
    .appName("netflix-silver-benchmark")
    .master("local[*]")
    .config("spark.hadoop.fs.s3a.endpoint", endpoint)
    .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
    .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
    .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
    .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
t_startup = time.perf_counter() - t0

t1 = time.perf_counter()
df = spark.read.csv(
    f"s3a://{bucket}/project/bronze/netflix_titles.csv",
    header=True,
    inferSchema=True,
    multiLine=True,
    escape='"',
)

repaired = (
    df.select(
        F.trim("show_id").alias("show_id"),
        F.trim("type").alias("content_type"),
        F.trim("title").alias("title"),
        F.coalesce(F.nullif(F.trim("director"), F.lit("")), F.lit("Unknown")).alias("director"),
        F.coalesce(F.nullif(F.trim(F.split(F.col("country"), ",").getItem(0)), F.lit("")), F.lit("Unknown")).alias("primary_country"),
        F.coalesce(F.nullif(F.trim(F.split(F.col("listed_in"), ",").getItem(0)), F.lit("")), F.lit("Unknown")).alias("primary_genre"),
        F.to_date(F.trim("date_added"), "MMMM d, yyyy").alias("added_date"),
        F.col("release_year").cast("int").alias("release_year"),
        F.when(F.col("duration").isNull() & F.col("rating").contains("min"), F.lit("Unrated"))
         .otherwise(F.coalesce(F.nullif(F.trim("rating"), F.lit("")), F.lit("Unrated"))).alias("rating"),
        F.when(F.col("duration").isNull() & F.col("rating").contains("min"), F.trim("rating"))
         .otherwise(F.nullif(F.trim("duration"), F.lit(""))).alias("duration_raw"),
    )
    .withColumn("added_year", F.year("added_date"))
    .withColumn("catalog_delay_years", F.col("added_year") - F.col("release_year"))
    .withColumn("duration_value", F.regexp_extract("duration_raw", r"^(\d+)", 1).cast("int"))
    .withColumn("duration_unit", F.when(F.lower("duration_raw").contains("min"), "min").otherwise("season"))
    .drop("duration_raw")
)

w = Window.partitionBy("show_id").orderBy(F.col("added_date").desc_nulls_last())
silver = repaired.withColumn("rn", F.row_number().over(w)).filter(F.col("rn") == 1).drop("rn")

silver.write.mode("overwrite").parquet(f"s3a://{bucket}/project/silver/spark/netflix_titles.parquet")
row_count = silver.count()
t_pipeline = time.perf_counter() - t1
t_total = time.perf_counter() - t0

print(f"PySpark rows written : {row_count}")
print(f"JVM/Session startup  : {t_startup:.2f}s")
print(f"Transform + S3 write : {t_pipeline:.2f}s")
print(f"Total PySpark time   : {t_total:.2f}s")
spark.stop()
