#!/usr/bin/env python3
"""
Membuat topology RabbitMQ untuk Disaster Data Aggregator.

Environment variables:
  RABBITMQ_HOST (default: localhost)
  RABBITMQ_PORT (default: 5672)
  RABBITMQ_USER (default: admin_disaster)
  RABBITMQ_PASSWORD (wajib diisi melalui environment)
  RABBITMQ_VHOST (default: /)

Jalankan dari root proyek:
  python src/setup_rabbitmq.py
"""

import os
import sys
import pika

EXCHANGE = "disaster.topic"
EXCHANGE_TYPE = "topic"

QUEUES = {
    "nasa_queue": ["source.nasa.extract"],
    "bnpb_queue": ["source.bnpb.extract"],
    "bmkg_queue": ["source.bmkg.extract"],
    "transform_queue": ["pipeline.transform"],
    "load_queue": ["pipeline.load"],
}

def main():
    password = os.getenv("RABBITMQ_PASSWORD")
    if not password:
        raise RuntimeError(
            "RABBITMQ_PASSWORD belum diatur. Atur environment variable "
            "terlebih dahulu; jangan simpan password di source code."
        )

    host = os.getenv("RABBITMQ_HOST", "localhost")
    port = int(os.getenv("RABBITMQ_PORT", "5672"))
    username = os.getenv("RABBITMQ_USER", "admin_disaster")
    vhost = os.getenv("RABBITMQ_VHOST", "/")

    credentials = pika.PlainCredentials(username, password)
    params = pika.ConnectionParameters(
        host=host,
        port=port,
        virtual_host=vhost,
        credentials=credentials,
        heartbeat=60,
        blocked_connection_timeout=30,
        connection_attempts=3,
        retry_delay=2,
    )

    connection = pika.BlockingConnection(params)
    channel = connection.channel()

    # Exchange durable agar tetap ada setelah broker restart.
    channel.exchange_declare(
        exchange=EXCHANGE,
        exchange_type=EXCHANGE_TYPE,
        durable=True,
    )

    # Queue dan binding dibuat idempotent: aman dijalankan berulang.
    for queue_name, routing_keys in QUEUES.items():
        channel.queue_declare(queue=queue_name, durable=True)
        for routing_key in routing_keys:
            channel.queue_bind(
                exchange=EXCHANGE,
                queue=queue_name,
                routing_key=routing_key,
            )
            print(f"Binding: {EXCHANGE} --[{routing_key}]--> {queue_name}")

    print("\nTopology RabbitMQ berhasil dibuat.")
    print(f"Exchange: {EXCHANGE} ({EXCHANGE_TYPE})")
    print(f"Queues: {len(QUEUES)}")
    connection.close()


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"Gagal membuat topology RabbitMQ: {exc}", file=sys.stderr)
        sys.exit(1)
