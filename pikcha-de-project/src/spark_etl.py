"""
PySpark ETL: ClickHouse Mart -> S3 MinIO.

Обрабатываются 12 полей из 30:
  1.  event_time               -> event_date, event_hour
  2.  status                   -> status_norm, is_success
  3.  generation_time_sec      -> generation_time_clean, generation_time_bucket
  4.  tokens_spent             -> tokens_clean (неотрицательное)
  5.  prompt_text              -> prompt_clean, prompt_len
  6.  style                    -> style_norm (lower + fallback "other")
  7.  plan_type                -> plan_norm (lower)
  8.  country                  -> country_norm (upper + UNKNOWN)
  9.  device_type              -> device_norm (lower)
  10. width, height            -> megapixels (width*height / 1_000_000)
  11. payment_id               -> is_paid (0/1)
  12. event_id                 -> dropDuplicates (дедупликация)

Читает:  ClickHouse pikcha.mart_events (JDBC)
Пишет:   s3a://pikcha-bucket/processed/events_parquet/
         s3a://pikcha-bucket/processed/events_csv/
"""

import os
import boto3
from pyspark.sql import SparkSession, functions as F
from src.config import (
    S3_ENDPOINT, S3_ACCESS_KEY, S3_SECRET_KEY, S3_BUCKET,
    CH_HOST, CH_PORT, CH_USER, CH_PASSWORD, CH_DB,
)

# Локальный JAR с classifier `all` — spark.jars.packages не поддерживает classifier
CLICKHOUSE_JAR = os.getenv("CLICKHOUSE_JAR", "/app/jars/clickhouse-jdbc-0.6.3-all.jar")

# Зависимости без classifier — тянутся из Maven при старте Spark
PACKAGES = (
    "org.apache.hadoop:hadoop-aws:3.3.4,"
    "com.amazonaws:aws-java-sdk-bundle:1.12.262"
)


def ensure_bucket() -> None:
    s3 = boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT,
        aws_access_key_id=S3_ACCESS_KEY,
        aws_secret_access_key=S3_SECRET_KEY,
    )
    try:
        s3.head_bucket(Bucket=S3_BUCKET)
        print(f"[spark_etl] Бакет '{S3_BUCKET}' уже существует")
    except Exception:
        s3.create_bucket(Bucket=S3_BUCKET)
        print(f"[spark_etl] Создан бакет '{S3_BUCKET}'")


def run() -> None:
    ensure_bucket()

    # Проверяем, что локальный JAR на месте (иначе будет непонятная ошибка)
    if not os.path.exists(CLICKHOUSE_JAR):
        raise FileNotFoundError(
            f"[spark_etl] Не найден JAR: {CLICKHOUSE_JAR}. "
            f"Скачайте clickhouse-jdbc-0.6.3-all.jar и положите в /app/jars/"
        )
    print(f"[spark_etl] Используем локальный JAR: {CLICKHOUSE_JAR}")

    spark = (
        SparkSession.builder
        .appName("PikchaSparkETL")
        .master("local[*]")
        .config("spark.jars", CLICKHOUSE_JAR)
        .config("spark.jars.packages", PACKAGES)
        .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", S3_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", S3_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    jdbc_url = f"jdbc:clickhouse://{CH_HOST}:{CH_PORT}/{CH_DB}"

    print(f"[spark_etl] Читаем ClickHouse mart_events через JDBC {jdbc_url}")
    df = (
        spark.read.format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", "mart_events")
        .option("user", CH_USER)
        .option("password", CH_PASSWORD)
        .option("driver", "com.clickhouse.jdbc.ClickHouseDriver")
        .load()
    )

    src_count = df.count()
    print(f"[spark_etl] Загружено строк из ClickHouse: {src_count}")

    # ============ ТРАНСФОРМАЦИИ (12 полей из 30) ============
    df_out = (
        df
        # (1) event_time -> event_date, event_hour
        .withColumn("event_time_ts", F.col("event_time").cast("timestamp"))
        .withColumn("event_date", F.to_date("event_time_ts"))
        .withColumn("event_hour", F.hour("event_time_ts"))

        # (2) status -> status_norm, is_success
        .withColumn("status_norm", F.lower(F.trim(F.col("status"))))
        .withColumn("is_success", F.when(F.col("status_norm") == "done", 1).otherwise(0).cast("int"))

        # (3) generation_time_sec -> clean + bucket
        .withColumn(
            "generation_time_clean",
            F.when(F.col("generation_time_sec").isNull(), F.lit(None))
             .when(F.col("generation_time_sec") < 0, F.lit(None))
             .otherwise(F.round(F.col("generation_time_sec").cast("double"), 2)),
        )
        .withColumn(
            "generation_time_bucket",
            F.when(F.col("generation_time_clean").isNull(), "unknown")
             .when(F.col("generation_time_clean") < 5, "0-5s")
             .when(F.col("generation_time_clean") < 15, "5-15s")
             .when(F.col("generation_time_clean") < 30, "15-30s")
             .otherwise("30s+"),
        )

        # (4) tokens_spent -> clean (неотрицательное)
        .withColumn(
            "tokens_clean",
            F.when(F.col("tokens_spent").isNull(), 0)
             .when(F.col("tokens_spent") < 0, 0)
             .otherwise(F.col("tokens_spent").cast("int")),
        )

        # (5) prompt_text -> prompt_clean, prompt_len
        .withColumn("prompt_clean", F.trim(F.col("prompt_text")))
        .withColumn("prompt_len", F.length(F.col("prompt_clean")))

        # (6) style -> style_norm
        .withColumn(
            "style_norm",
            F.when(F.col("style").isNull(), "other")
             .otherwise(F.lower(F.trim(F.col("style")))),
        )

        # (7) plan_type -> plan_norm
        .withColumn(
            "plan_norm",
            F.when(F.col("plan_type").isNull(), "unknown")
             .otherwise(F.lower(F.trim(F.col("plan_type")))),
        )

        # (8) country -> country_norm
        .withColumn("country_norm", F.upper(F.coalesce(F.col("country"), F.lit("UNKNOWN"))))

        # (9) device_type -> device_norm
        .withColumn(
            "device_norm",
            F.when(F.col("device_type").isNull(), "unknown")
             .otherwise(F.lower(F.trim(F.col("device_type")))),
        )

        # (10) width * height -> megapixels
        .withColumn(
            "megapixels",
            F.round(
                (F.col("width").cast("double") * F.col("height").cast("double")) / 1_000_000.0,
                2,
            ),
        )

        # (11) payment_id -> is_paid
        .withColumn("is_paid", F.when(F.col("payment_id").isNotNull(), 1).otherwise(0).cast("int"))

        # (12) дедупликация по event_id
        .dropDuplicates(["event_id"])
    )

    parquet_path = f"s3a://{S3_BUCKET}/processed/events_parquet/"
    csv_path = f"s3a://{S3_BUCKET}/processed/events_csv/"

    print(f"[spark_etl] Пишем Parquet -> {parquet_path}")
    df_out.coalesce(1).write.mode("overwrite").parquet(parquet_path)

    print(f"[spark_etl] Пишем CSV -> {csv_path}")
    df_out.coalesce(1).write.mode("overwrite").option("header", "true").csv(csv_path)

    out_count = df_out.count()
    print(f"[spark_etl] Готово. Обработано строк: {out_count}")
    print(f"[spark_etl] Файлы в MinIO: s3://{S3_BUCKET}/processed/")

    spark.stop()


if __name__ == "__main__":
    run()