"""
Экспорт отчёта о содержимом MinIO в /app/output/.

Сохраняет:
  - minio_files.txt   — человекочитаемый листинг объектов в бакете
  - minio_report.json — то же в JSON (для автоматики)
  - part-*.csv        — скачанный CSV из processed/events_csv/

Читает:  S3 MinIO (boto3)
Пишет:   /app/output/  (маунт ./output:/app/output в docker-compose.yml)
"""

import os
import json
from datetime import datetime
import boto3
from src.config import S3_ENDPOINT, S3_ACCESS_KEY, S3_SECRET_KEY, S3_BUCKET

OUTPUT_DIR = os.getenv("OUTPUT_DIR", "/app/output")


def _human_size(n: int) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024:
            return f"{n:.1f}{unit}"
        n /= 1024
    return f"{n:.1f}TB"


def run() -> None:
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    s3 = boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT,
        aws_access_key_id=S3_ACCESS_KEY,
        aws_secret_access_key=S3_SECRET_KEY,
    )

    # 1. Листим все объекты в бакете
    objects = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=S3_BUCKET):
        for obj in page.get("Contents", []):
            objects.append({
                "key": obj["Key"],
                "size_bytes": obj["Size"],
                "last_modified": obj["LastModified"].isoformat(),
            })

    if not objects:
        print(f"[export_report] Бакет '{S3_BUCKET}' пуст — нечего экспортировать.")
        return

    # 2. minio_files.txt — человекочитаемый листинг
    listing_path = os.path.join(OUTPUT_DIR, "minio_files.txt")
    total = sum(o["size_bytes"] for o in objects)
    with open(listing_path, "w", encoding="utf-8") as f:
        f.write("# MinIO bucket listing\n")
        f.write(f"# Bucket:    {S3_BUCKET}\n")
        f.write(f"# Endpoint:  {S3_ENDPOINT}\n")
        f.write(f"# Generated: {datetime.now().isoformat(timespec='seconds')}\n")
        f.write(f"# Objects:   {len(objects)}\n")
        f.write(f"# Total:     {_human_size(total)} ({total} bytes)\n")
        f.write("#\n")
        f.write(f"{'SIZE':>12}  {'LAST_MODIFIED':<26}  {'KEY'}\n")
        f.write("-" * 100 + "\n")
        for o in sorted(objects, key=lambda x: x["key"]):
            f.write(
                f"{_human_size(o['size_bytes']):>12}  "
                f"{o['last_modified']:<26}  "
                f"s3://{S3_BUCKET}/{o['key']}\n"
            )

    # 3. minio_report.json — для автоматики
    report_path = os.path.join(OUTPUT_DIR, "minio_report.json")
    with open(report_path, "w", encoding="utf-8") as f:
        json.dump(
            {
                "bucket": S3_BUCKET,
                "endpoint": S3_ENDPOINT,
                "generated_at": datetime.now().isoformat(timespec="seconds"),
                "objects_count": len(objects),
                "total_size_bytes": total,
                "objects": objects,
            },
            f,
            ensure_ascii=False,
            indent=2,
        )

    # 4. Скачиваем CSV из processed/events_csv/
    csv_objects = [
        o for o in objects
        if o["key"].startswith("processed/events_csv/") and o["key"].endswith(".csv")
    ]
    for obj in csv_objects:
        local_name = os.path.basename(obj["key"])
        local_path = os.path.join(OUTPUT_DIR, local_name)
        s3.download_file(S3_BUCKET, obj["key"], local_path)
        print(f"[export_report] CSV скачан: {local_path}")

    print(f"[export_report] Листинг:     {listing_path}")
    print(f"[export_report] JSON-отчёт:  {report_path}")
    print(f"[export_report] Объектов:    {len(objects)}")
    print(f"[export_report] Общий размер: {_human_size(total)}")


if __name__ == "__main__":
    run()