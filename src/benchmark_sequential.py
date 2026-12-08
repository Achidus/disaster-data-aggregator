
import csv
import subprocess
import sys
import time
from pathlib import Path
from datetime import datetime, timezone

BASE_DIR = Path(__file__).resolve().parent.parent

TASKS = [
    ("NASA", "etl_nasa.py"),
    ("BNPB", "etl_bnpb.py"),
    ("BMKG", "etl_bmkg.py"),
]


def main():
    results = []
    total_start = time.perf_counter()

    print("=" * 60)
    print("BENCHMARK SEQUENTIAL")
    print("=" * 60)

    for source, script in TASKS:
        script_path = BASE_DIR / "src" / script

        print(f"\nMemproses {source}...")
        start = time.perf_counter()

        subprocess.run(
            [sys.executable, str(script_path)],
            cwd=BASE_DIR,
            check=True,
        )

        duration = time.perf_counter() - start

        results.append({
            "source": source,
            "script": script,
            "duration_seconds": round(duration, 6),
        })

        print(f"Durasi {source}: {duration:.3f} detik")

    total_duration = time.perf_counter() - total_start

    output_dir = BASE_DIR / "results"
    output_dir.mkdir(exist_ok=True)

    output_file = output_dir / "benchmark_sequential.csv"

    with output_file.open("w", newline="") as file:
        writer = csv.DictWriter(
            file,
            fieldnames=[
                "source",
                "script",
                "duration_seconds",
            ],
        )
        writer.writeheader()
        writer.writerows(results)

    print("\n" + "=" * 60)
    print("HASIL BENCHMARK SEQUENTIAL")
    print("=" * 60)

    for result in results:
        print(
            f"{result['source']}: "
            f"{result['duration_seconds']:.3f} detik"
        )

    print(f"\nTotal waktu sequential: {total_duration:.3f} detik")
    print(f"CSV tersimpan: {output_file}")


if __name__ == "__main__":
    main()
