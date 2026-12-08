
import json
import os
import sys
import time
import uuid
from datetime import datetime, timezone

import pika

EXCHANGE = "disaster.topic"

TASKS = [
    {
        "source": "nasa",
        "script": "etl_nasa.py",
    },
    {
        "source": "bnpb",
        "script": "etl_bnpb.py",
    },
    {
        "source": "bmkg",
        "script": "etl_bmkg.py",
    },
]


def main():
    password = os.getenv("RABBITMQ_PASSWORD")

    if not password:
        raise RuntimeError("RABBITMQ_PASSWORD belum diatur.")

    credentials = pika.PlainCredentials(
        os.getenv("RABBITMQ_USER", "admin_disaster"),
        password,
    )

    parameters = pika.ConnectionParameters(
        host=os.getenv("RABBITMQ_HOST", "localhost"),
        port=int(os.getenv("RABBITMQ_PORT", "5672")),
        virtual_host=os.getenv("RABBITMQ_VHOST", "/"),
        credentials=credentials,
        heartbeat=60,
    )

    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()

    channel.exchange_declare(
        exchange=EXCHANGE,
        exchange_type="topic",
        durable=True,
    )

    channel.queue_declare(
        queue="parallel_queue",
        durable=True,
    )

    channel.queue_bind(
        exchange=EXCHANGE,
        queue="parallel_queue",
        routing_key="benchmark.parallel",
    )

    print("Mengirim 3 tugas benchmark paralel...")

    publish_start = time.perf_counter()

    for task in TASKS:
        message = {
            "task_id": str(uuid.uuid4()),
            "source": task["source"],
            "script": task["script"],
            "created_at": datetime.now(
                timezone.utc
            ).isoformat(),
        }

        channel.basic_publish(
            exchange=EXCHANGE,
            routing_key="benchmark.parallel",
            body=json.dumps(message),
            properties=pika.BasicProperties(
                delivery_mode=2,
                content_type="application/json",
            ),
            mandatory=True,
        )

        print(f"Terkirim: {task['source']}")

    publish_duration = time.perf_counter() - publish_start

    connection.close()

    print("\nSemua tugas berhasil dikirim.")
    print(f"Waktu pengiriman: {publish_duration:.4f} detik")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"Gagal: {exc}", file=sys.stderr)
        sys.exit(1)
