import json
import os
import pika
from datetime import datetime, timezone

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
RABBITMQ_PORT = int(os.getenv("RABBITMQ_PORT", "5672"))
RABBITMQ_USER = os.getenv("RABBITMQ_USER", "admin_disaster")
RABBITMQ_PASSWORD = os.getenv("RABBITMQ_PASSWORD")
RABBITMQ_VHOST = os.getenv("RABBITMQ_VHOST", "/")

EXCHANGE = "disaster.topic"

TASKS = [
    ("source.nasa.extract", "nasa"),
    ("source.bnpb.extract", "bnpb"),
    ("source.bmkg.extract", "bmkg"),
]

def main():
    if not RABBITMQ_PASSWORD:
        raise RuntimeError("RABBITMQ_PASSWORD belum diatur.")

    credentials = pika.PlainCredentials(
        RABBITMQ_USER,
        RABBITMQ_PASSWORD
    )

    connection = pika.BlockingConnection(
        pika.ConnectionParameters(
            host=RABBITMQ_HOST,
            port=RABBITMQ_PORT,
            virtual_host=RABBITMQ_VHOST,
            credentials=credentials
        )
    )

    channel = connection.channel()
    channel.exchange_declare(
        exchange=EXCHANGE,
        exchange_type="topic",
        durable=True
    )

    for routing_key, source in TASKS:
        message = {
            "source": source,
            "trigger": "daily_scheduler",
            "scheduled_at": datetime.now(
                timezone.utc
            ).isoformat()
        }

        channel.basic_publish(
            exchange=EXCHANGE,
            routing_key=routing_key,
            body=json.dumps(message),
            properties=pika.BasicProperties(
                delivery_mode=2,
                content_type="application/json"
            )
        )

        print(f"Pesan ETL {source.upper()} berhasil dikirim.")

    connection.close()
    print("Scheduler selesai mengirim seluruh tugas ETL.")

if __name__ == "__main__":
    main()
