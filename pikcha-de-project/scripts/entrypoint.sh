#!/bin/sh
set -e

echo "=========================================="
echo "  PIKCHA DE PROJECT — PIPELINE START"
echo "=========================================="

echo "[1/6] Generate events -> MongoDB"
python -m src.generator

echo "[2/6] MongoDB -> Kafka"
python -m src.mongo_to_kafka

echo "[3/6] Kafka -> ClickHouse RAW"
python -m src.kafka_to_clickhouse

echo "[4/6] ClickHouse RAW -> Mart"
python -m src.clickhouse_mart

echo "[5/6] PySpark: ClickHouse Mart -> S3 MinIO"
python -m src.spark_etl

echo "[6/6] Export MinIO report -> /app/output"
python -m src.export_report

echo "=========================================="
echo "  PIPELINE FINISHED SUCCESSFULLY"
echo "=========================================="

tail -f /dev/null