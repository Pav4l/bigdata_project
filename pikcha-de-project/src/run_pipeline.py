"""
Ручной запуск всего пайплайна одной командой:
    python -m src.run_pipeline
"""

from src import generator, mongo_to_kafka, kafka_to_clickhouse, clickhouse_mart, spark_etl

def main() -> None:
    print("=== [1/5] Python -> MongoDB ===")
    generator.run()
    print("=== [2/5] MongoDB -> Kafka ===")
    mongo_to_kafka.run()
    print("=== [3/5] Kafka -> ClickHouse RAW ===")
    kafka_to_clickhouse.run()
    print("=== [4/5] ClickHouse RAW -> Mart ===")
    clickhouse_mart.run()
    print("=== [5/5] PySpark: Mart -> S3 ===")
    spark_etl.run()
    print("=== PIPELINE FINISHED ===")


if __name__ == "__main__":
    main()