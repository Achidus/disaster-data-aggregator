
import csv
import statistics
import subprocess
import sys
import time
from pathlib import Path
from datetime import datetime

BASE_DIR = Path(__file__).resolve().parent.parent
REPETITIONS = 5

TASKS = [
    ("NASA", "etl_nasa.py"),
    ("BNPB", "etl_bnpb.py"),
    ("BMKG", "etl_bmkg.py"),
]


def run_benchmark():
    results = []

    for repetition in range(1, REPETITIONS + 1):
        print(f"\n{'=' * 55}")
        print(f"PENGUJIAN SEQUENTIAL KE-{repetition}")
        print("=" * 55)

        round_start = time.perf_counter()

        for source, script in TASKS:
            script_path = BASE_DIR / "src" / script

            print(f"\nMemproses {source}...")

            start = time.perf_counter()

            subprocess.run(
                [sys.executable, str(script_path)],
                cwd=BASE_DIR,
                check=True,
                stdout=subprocess.DEVNULL,
            )

            duration = time.perf_counter() - start

            results.append({
                "repetition": repetition,
                "source": source,
                "duration_seconds": round(duration, 6),
            })

            print(f"{source}: {duration:.3f} detik")

        total_duration = time.perf_counter() - round_start

        print(
            f"\nTotal sequential pengujian "
            f"{repetition}: {total_duration:.3f} detik"
        )

    output_dir = BASE_DIR / "results"
    output_dir.mkdir(exist_ok=True)

    output_file = output_dir / "benchmark_sequential_repeat.csv"

    with output_file.open("w", newline="") as file:
        writer = csv.DictWriter(
            file,
            fieldnames=[
                "repetition",
                "source",
                "duration_seconds",
            ],
        )
        writer.writeheader()
        writer.writerows(results)

    totals = []

    for repetition in range(1, REPETITIONS + 1):
        total = sum(
            item["duration_seconds"]
            for item in results
            if item["repetition"] == repetition
        )
        totals.append(total)

    print("\n" + "=" * 55)
    print("RINGKASAN BENCHMARK SEQUENTIAL")
    print("=" * 55)

    for i, total in enumerate(totals, start=1):
        print(f"Pengujian {i}: {total:.3f} detik")

    print(f"\nRata-rata : {statistics.mean(totals):.3f} detik")
    print(f"Median    : {statistics.median(totals):.3f} detik")
    print(f"Std Dev   : {statistics.stdev(totals):.3f} detik")

    print(f"\nHasil CSV: {output_file}")


if __name__ == "__main__":
    run_benchmark()
