
import csv
import json
import os
import statistics
import subprocess
import sys
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pika

BASE_DIR = Path(__file__).resolve().parent.parent
REPETITIONS = 5

EXCHANGE = "disaster.topic"
QUEUE = "parallel_queue"

TASKS = [
    ("nasa", "etl_nasa.py"),
    ("bnpb", "etl_bnpb.py"),
    ("bmkg", "etl_bmkg.py"),
]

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
)

results = []
results_lock = threading.Lock()


def worker(worker_id, ready_event, start_event, done_event, errors):
    connection = None

    try:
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

        channel.basic_qos(prefetch_count=1)

        def callback(ch, method, properties, body):
            task = json.loads(body.decode("utf-8"))
            source = task["source"]
            script = task["script"]

            started = time.perf_counter()

            print(
                f"Worker {worker_id} menerima {source}",
                flush=True,
            )

            try:
                subprocess.run(
                    [sys.executable, str(BASE_DIR / "src" / script)],
                    cwd=BASE_DIR,
                    check=True,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.PIPE,
                    text=True,
                )

                finished = time.perf_counter()
                duration = finished - started

                with results_lock:
                    results.append({
                        "source": source,
                        "worker": worker_id,
                        "start": started,
                        "finish": finished,
                        "duration": duration,
                    })

                ch.basic_ack(delivery_tag=method.delivery_tag)

                print(
                    f"Worker {worker_id}: {source} selesai "
                    f"({duration:.3f} detik), ACK",
                    flush=True,
                )

            except Exception as exc:
                errors.append(f"{source}: {exc}")
                ch.basic_nack(
                    delivery_tag=method.delivery_tag,
                    requeue=False,
                )

            finally:
                done_event.set()
                ch.stop_consuming()

        channel.basic_consume(
            queue=QUEUE,
            on_message_callback=callback,
        )

        ready_event.set()
        start_event.wait()

        channel.start_consuming()

    except Exception as exc:
        errors.append(f"{worker_id}: {exc}")
        ready_event.set()
        done_event.set()

    finally:
        if connection and connection.is_open:
            connection.close()


def main():
    global results

    all_rounds = []

    for repetition in range(1, REPETITIONS + 1):
        print("\n" + "=" * 55)
        print(f"BENCHMARK PARALLEL KE-{repetition}")
        print("=" * 55)

        results = []
        errors = []

        connection = pika.BlockingConnection(parameters)
        channel = connection.channel()

        channel.exchange_declare(
            exchange=EXCHANGE,
            exchange_type="topic",
            durable=True,
        )

        channel.queue_declare(queue=QUEUE, durable=True)

        # Pastikan tidak ada pesan sisa dari pengujian sebelumnya.
        channel.queue_purge(queue=QUEUE)
        connection.close()

        ready_events = [threading.Event() for _ in range(3)]
        done_events = [threading.Event() for _ in range(3)]
        start_events = [threading.Event() for _ in range(3)]

        threads = []

        for i in range(3):
            thread = threading.Thread(
                target=worker,
                args=(
                    f"worker-{i + 1}",
                    ready_events[i],
                    start_events[i],
                    done_events[i],
                    errors,
                ),
            )
            thread.start()
            threads.append(thread)

        if not all(event.wait(timeout=20) for event in ready_events):
            raise RuntimeError("Worker gagal siap dalam 20 detik.")

        # Semua Worker mulai menunggu pesan.
        for event in start_events:
            event.set()

        time.sleep(0.3)

        producer_connection = pika.BlockingConnection(parameters)
        producer_channel = producer_connection.channel()

        round_start = time.perf_counter()

        for source, script in TASKS:
            message = {
                "task_id": str(uuid.uuid4()),
                "source": source,
                "script": script,
                "created_at": datetime.now(timezone.utc).isoformat(),
            }

            producer_channel.basic_publish(
                exchange=EXCHANGE,
                routing_key="benchmark.parallel",
                body=json.dumps(message),
                properties=pika.BasicProperties(
                    delivery_mode=2,
                    content_type="application/json",
                ),
                mandatory=True,
            )

        producer_connection.close()

        # Tunggu semua Worker menyelesaikan satu tugas.
        for event in done_events:
            if not event.wait(timeout=180):
                errors.append("Timeout: tugas tidak selesai dalam 180 detik.")

        for thread in threads:
            thread.join(timeout=10)

        if errors:
            raise RuntimeError("; ".join(errors))

        if len(results) != 3:
            raise RuntimeError(
                f"Jumlah pekerjaan selesai tidak sesuai: {len(results)}"
            )

        makespan = max(r["finish"] for r in results) - min(
            r["start"] for r in results
        )

        wall_time = time.perf_counter() - round_start

        all_rounds.append({
            "repetition": repetition,
            "makespan_seconds": makespan,
            "wall_time_seconds": wall_time,
        })

        for result in results:
            print(
                f"{result['source'].upper()} - "
                f"{result['worker']}: "
                f"{result['duration']:.3f} detik"
            )

        print(f"Makespan: {makespan:.3f} detik")
        print(f"Waktu total termasuk antrean: {wall_time:.3f} detik")

    output_dir = BASE_DIR / "results"
    output_dir.mkdir(exist_ok=True)

    output_file = output_dir / "benchmark_parallel_repeat.csv"

    with output_file.open("w", newline="") as file:
        writer = csv.DictWriter(
            file,
            fieldnames=[
                "repetition",
                "makespan_seconds",
                "wall_time_seconds",
            ],
        )
        writer.writeheader()
        writer.writerows(all_rounds)

    makespans = [
        row["makespan_seconds"] for row in all_rounds
    ]

    print("\n" + "=" * 55)
    print("RINGKASAN BENCHMARK PARALLEL")
    print("=" * 55)

    for row in all_rounds:
        print(
            f"Pengujian {row['repetition']}: "
            f"{row['makespan_seconds']:.3f} detik"
        )

    print(
        f"\nRata-rata makespan: "
        f"{statistics.mean(makespans):.3f} detik"
    )
    print(
        f"Median: {statistics.median(makespans):.3f} detik"
    )
    print(
        f"Std Dev: {statistics.stdev(makespans):.3f} detik"
    )

    print(f"\nHasil CSV: {output_file}")


if __name__ == "__main__":
    main()
