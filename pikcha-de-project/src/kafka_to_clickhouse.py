import json
import uuid
from datetime import datetime
from kafka import KafkaConsumer
import clickhouse_connect
from src.config import (
    KAFKA_BOOTSTRAP, KAFKA_TOPIC,
    CH_HOST, CH_PORT, CH_USER, CH_PASSWORD, CH_DB,
)
from src.schema import FIELDS


COLUMNS = FIELDS


def _to_row(doc: dict) -> list:
    et = doc.get("event_time")
    if isinstance(et, str):
        et = datetime.fromisoformat(et.replace("Z", "+00:00")).replace(tzinfo=None)
    doc["event_time"] = et

    row = []
    for f in COLUMNS:
        val = doc.get(f)
        if val is None:
            row.append(None)
        elif f == "is_mobile":
            row.append(1 if val else 0)
        else:
            row.append(val)
    return row


def run() -> None:
    ch = clickhouse_connect.get_client(
        host=CH_HOST, port=CH_PORT,
        username=CH_USER, password=CH_PASSWORD,
        database=CH_DB,
    )
    ch.command("TRUNCATE TABLE pikcha.raw_events")

    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=[KAFKA_BOOTSTRAP],
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id="pikcha_consumer",   # ← СТАБИЛЬНЫЙ, а не random
        consumer_timeout_ms=15000,
    )

    buffer = []
    total = 0
    for msg in consumer:
        try:
            doc = json.loads(msg.value.decode("utf-8"))
            buffer.append(_to_row(doc))
            if len(buffer) >= 1000:
                ch.insert("pikcha.raw_events", buffer, column_names=COLUMNS)
                total += len(buffer)
                buffer = []
        except Exception as e:
            print(f"[kafka_to_clickhouse] Ошибка на сообщении: {e}")

    if buffer:
        ch.insert("pikcha.raw_events", buffer, column_names=COLUMNS)
        total += len(buffer)

    consumer.close()
    print(f"[kafka_to_clickhouse] Вставлено {total} строк в pikcha.raw_events")


if __name__ == "__main__":
    run()