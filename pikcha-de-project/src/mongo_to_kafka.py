import json
import time
import uuid
from pymongo import MongoClient
from kafka import KafkaProducer, KafkaAdminClient
from kafka.errors import UnknownTopicOrPartitionError
from src.config import MONGO_URI, MONGO_DB, KAFKA_BOOTSTRAP, KAFKA_TOPIC


def _reset_topic() -> None:
    """Удаляем топик, чтобы каждый прогон был с чистого листа."""
    admin = KafkaAdminClient(bootstrap_servers=[KAFKA_BOOTSTRAP])
    try:
        admin.delete_topics([KAFKA_TOPIC])
        print(f"[mongo_to_kafka] Топик '{KAFKA_TOPIC}' удалён (будет создан заново)")
    except UnknownTopicOrPartitionError:
        print(f"[mongo_to_kafka] Топик '{KAFKA_TOPIC}' не существовал")
    except Exception as e:
        print(f"[mongo_to_kafka] Warning: не удалось удалить топик: {e}")
    finally:
        admin.close()
    # Даём Kafka время завершить удаление (асинхронная операция)
    time.sleep(3)


def run() -> None:
    _reset_topic()

    mongo = MongoClient(MONGO_URI)
    col = mongo[MONGO_DB]["events_raw"]

    producer = KafkaProducer(
        bootstrap_servers=[KAFKA_BOOTSTRAP],
        value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
    )

    count = 0
    for doc in col.find():
        doc.pop("_id", None)
        producer.send(KAFKA_TOPIC, value=doc)
        count += 1

    producer.flush()
    producer.close()

    print(f"[mongo_to_kafka] Отправлено {count} событий в Kafka топик '{KAFKA_TOPIC}'")


if __name__ == "__main__":
    run()