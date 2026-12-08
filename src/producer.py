
import json
import os
import sys
import uuid
from datetime import datetime, timezone

import pika

EXCHANGE = "disaster.topic"

TASKS = [
    {
        "source": "nasa",
        "routing_key": "source.nasa.extract",
        "input_file": "datasets/raw/nasa/",
        "output_file": "datasets/processed/nasa_hotspot_2024_2025.csv",
    },
    {
        "source": "bnpb",
        "routing_key": "source.bnpb.extract",
        "input_file": "datasets/raw/bnpb/",
        "output_file": "datasets/processed/bnpb_karhutla_2024_2025.csv",
    },
    {
        "source": "bmkg",
        "routing_key": "source.bmkg.extract",
        "input_file": "datasets/raw/bmkg/96615/",
        "output_file": "datasets/processed/bmkg_96615_2025.csv",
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

    for task in TASKS:
        message = {
            "task_id": str(uuid.uuid4()),
            "source": task["source"],
            "input_file": task["input_file"],
            "output_file": task["output_file"],
            "created_at": datetime.now(timezone.utc).isoformat(),
        }

        channel.basic_publish(
            exchange=EXCHANGE,
            routing_key=task["routing_key"],
            body=json.dumps(message),
            properties=pika.BasicProperties(
                delivery_mode=2,
                content_type="application/json",
            ),
            mandatory=True,
        )

        print(
            f"Pesan terkirim: {task['source']} "
            f"-> {task['routing_key']}"
        )

    connection.close()
    print("\nSemua pesan berhasil dikirim.")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"Gagal mengirim pesan: {exc}", file=sys.stderr)
        sys.exit(1)
