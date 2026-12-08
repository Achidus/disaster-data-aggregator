
import json
import os
import subprocess
import sys
from pathlib import Path

import pika

BASE_DIR = Path(__file__).resolve().parent.parent
EXCHANGE = "disaster.topic"

QUEUE_TASKS = {
    "nasa_queue": {
        "routing_key": "source.nasa.extract",
        "script": "etl_nasa.py",
    },
    "bnpb_queue": {
        "routing_key": "source.bnpb.extract",
        "script": "etl_bnpb.py",
    },
    "bmkg_queue": {
        "routing_key": "source.bmkg.extract",
        "script": "etl_bmkg.py",
    },
}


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

    channel.basic_qos(prefetch_count=1)

    def callback(ch, method, properties, body):
        routing_key = method.routing_key

        task = next(
            (
                config
                for config in QUEUE_TASKS.values()
                if config["routing_key"] == routing_key
            ),
            None,
        )

        if task is None:
            print(f"Routing key tidak dikenal: {routing_key}")
            ch.basic_nack(
                delivery_tag=method.delivery_tag,
                requeue=False,
            )
            return

        try:
            message = json.loads(body.decode("utf-8"))

            script_path = BASE_DIR / "src" / task["script"]

            print("\n" + "=" * 55)
            print(f"Sumber data : {message.get('source')}")
            print(f"Task ID     : {message.get('task_id')}")
            print(f"ETL         : {task['script']}")
            print("=" * 55)

            subprocess.run(
                [sys.executable, str(script_path)],
                cwd=BASE_DIR,
                check=True,
            )

            ch.basic_ack(
                delivery_tag=method.delivery_tag
            )

            print(f"ACK: {routing_key} berhasil diproses.")

        except Exception as exc:
            print(f"Gagal memproses {routing_key}: {exc}")

            ch.basic_nack(
                delivery_tag=method.delivery_tag,
                requeue=False,
            )

    for queue_name, config in QUEUE_TASKS.items():
        channel.queue_declare(
            queue=queue_name,
            durable=True,
        )

        channel.queue_bind(
            exchange=EXCHANGE,
            queue=queue_name,
            routing_key=config["routing_key"],
        )

        channel.basic_consume(
            queue=queue_name,
            on_message_callback=callback,
        )

        print(f"Worker mendengarkan: {queue_name}")

    print("\nWorker aktif. Menunggu pesan RabbitMQ...")
    print("Tekan CTRL+C untuk menghentikan worker.")

    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        print("\nWorker dihentikan.")
    finally:
        if connection.is_open:
            connection.close()


if __name__ == "__main__":
    main()
