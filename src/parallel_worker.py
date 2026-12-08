
import json
import os
import socket
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import pika

BASE_DIR = Path(__file__).resolve().parent.parent
EXCHANGE = "disaster.topic"
QUEUE = "parallel_queue"

WORKER_ID = os.getenv(
    "WORKER_ID",
    f"{socket.gethostname()}-{os.getpid()}",
)


def timestamp():
    return datetime.now(timezone.utc).isoformat()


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
        heartbeat=600,
        blocked_connection_timeout=30,
    )

    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()

    channel.exchange_declare(
        exchange=EXCHANGE,
        exchange_type="topic",
        durable=True,
    )

    channel.queue_declare(queue=QUEUE, durable=True)
    channel.queue_bind(
        exchange=EXCHANGE,
        queue=QUEUE,
        routing_key="benchmark.parallel",
    )

    # Satu pekerjaan belum selesai per Worker.
    channel.basic_qos(prefetch_count=1)

    def callback(ch, method, properties, body):
        try:
            task = json.loads(body.decode("utf-8"))
            source = task["source"]
            script_name = task["script"]

            script_path = BASE_DIR / "src" / script_name

            if not script_path.is_file():
                raise FileNotFoundError(script_path)

            started_at = timestamp()
            start_clock = time.perf_counter()

            print("\n" + "=" * 55, flush=True)
            print(f"WORKER ID : {WORKER_ID}", flush=True)
            print(f"TASK ID   : {task['task_id']}", flush=True)
            print(f"SUMBER    : {source}", flush=True)
            print(f"MULAI     : {started_at}", flush=True)
            print(f"ETL       : {script_name}", flush=True)
            print("=" * 55, flush=True)

            subprocess.run(
                [sys.executable, str(script_path)],
                cwd=BASE_DIR,
                check=True,
            )

            duration = time.perf_counter() - start_clock
            finished_at = timestamp()

            print(f"SELESAI   : {finished_at}", flush=True)
            print(f"DURASI    : {duration:.3f} detik", flush=True)

            ch.basic_ack(
                delivery_tag=method.delivery_tag
            )

            print(
                f"ACK BERHASIL: {source} oleh {WORKER_ID}",
                flush=True,
            )

        except Exception as exc:
            print(f"TUGAS GAGAL: {exc}", flush=True)
            ch.basic_nack(
                delivery_tag=method.delivery_tag,
                requeue=False,
            )

    channel.basic_consume(
        queue=QUEUE,
        on_message_callback=callback,
    )

    print(f"Worker aktif: {WORKER_ID}")
    print(f"Mendengarkan queue: {QUEUE}")
    print("Menunggu tugas benchmark...")

    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        print(f"\nWorker dihentikan: {WORKER_ID}")
    finally:
        if connection.is_open:
            connection.close()


if __name__ == "__main__":
    main()
