
import csv
import statistics
from pathlib import Path

import matplotlib.pyplot as plt

BASE_DIR = Path(__file__).resolve().parent.parent
RESULTS_DIR = BASE_DIR / "results"

SEQUENTIAL_FILE = RESULTS_DIR / "benchmark_sequential_repeat.csv"
PARALLEL_FILE = RESULTS_DIR / "benchmark_parallel_repeat.csv"


def read_csv(path):
    if not path.exists():
        raise FileNotFoundError(f"File tidak ditemukan: {path}")

    with path.open("r", newline="") as file:
        return list(csv.DictReader(file))


def main():
    sequential_rows = read_csv(SEQUENTIAL_FILE)
    parallel_rows = read_csv(PARALLEL_FILE)

    # Hitung total waktu setiap pengujian sequential.
    sequential_totals = {}

    for row in sequential_rows:
        repetition = int(row["repetition"])
        duration = float(row["duration_seconds"])

        sequential_totals.setdefault(repetition, 0)
        sequential_totals[repetition] += duration

    sequential_times = list(sequential_totals.values())

    # Ambil hasil parallel.
    parallel_makespans = [
        float(row["makespan_seconds"])
        for row in parallel_rows
    ]

    parallel_wall_times = [
        float(row["wall_time_seconds"])
        for row in parallel_rows
    ]

    if not sequential_times or not parallel_makespans:
        raise ValueError("Data benchmark kosong.")

    sequential_avg = statistics.mean(sequential_times)
    parallel_avg = statistics.mean(parallel_makespans)
    wall_avg = statistics.mean(parallel_wall_times)

    sequential_std = statistics.stdev(sequential_times)
    parallel_std = statistics.stdev(parallel_makespans)

    # Perhitungan performa.
    speedup_makespan = sequential_avg / parallel_avg
    speedup_wall = sequential_avg / wall_avg

    efficiency_makespan = speedup_makespan / 3 * 100
    efficiency_wall = speedup_wall / 3 * 100

    reduction_makespan = (
        (sequential_avg - parallel_avg) / sequential_avg
    ) * 100

    reduction_wall = (
        (sequential_avg - wall_avg) / sequential_avg
    ) * 100

    summary = [
        {
            "metric": "Sequential average",
            "value": round(sequential_avg, 6),
            "unit": "seconds",
        },
        {
            "metric": "Sequential standard deviation",
            "value": round(sequential_std, 6),
            "unit": "seconds",
        },
        {
            "metric": "Parallel makespan average",
            "value": round(parallel_avg, 6),
            "unit": "seconds",
        },
        {
            "metric": "Parallel makespan standard deviation",
            "value": round(parallel_std, 6),
            "unit": "seconds",
        },
        {
            "metric": "Parallel wall time average",
            "value": round(wall_avg, 6),
            "unit": "seconds",
        },
        {
            "metric": "Speedup based on makespan",
            "value": round(speedup_makespan, 4),
            "unit": "times",
        },
        {
            "metric": "Speedup based on wall time",
            "value": round(speedup_wall, 4),
            "unit": "times",
        },
        {
            "metric": "Efficiency based on makespan",
            "value": round(efficiency_makespan, 2),
            "unit": "percent",
        },
        {
            "metric": "Efficiency based on wall time",
            "value": round(efficiency_wall, 2),
            "unit": "percent",
        },
        {
            "metric": "Time reduction based on makespan",
            "value": round(reduction_makespan, 2),
            "unit": "percent",
        },
        {
            "metric": "Time reduction based on wall time",
            "value": round(reduction_wall, 2),
            "unit": "percent",
        },
    ]

    RESULTS_DIR.mkdir(exist_ok=True)

    summary_file = RESULTS_DIR / "benchmark_summary.csv"

    with summary_file.open("w", newline="") as file:
        writer = csv.DictWriter(
            file,
            fieldnames=["metric", "value", "unit"],
        )
        writer.writeheader()
        writer.writerows(summary)

    # Grafik perbandingan.
    labels = ["Sequential", "Parallel Makespan", "Parallel Wall Time"]
    values = [sequential_avg, parallel_avg, wall_avg]

    plt.figure(figsize=(9, 5))
    bars = plt.bar(labels, values)

    plt.title("Perbandingan Waktu Pemrosesan ETL")
    plt.ylabel("Waktu (detik)")
    plt.xlabel("Metode Pemrosesan")

    plt.bar_label(
        bars,
        labels=[f"{value:.3f} s" for value in values],
        padding=4,
    )

    plt.tight_layout()

    chart_file = RESULTS_DIR / "benchmark_comparison.png"
    plt.savefig(chart_file, dpi=300)
    plt.close()

    # Tampilkan hasil.
    print("\n" + "=" * 55)
    print("RINGKASAN BENCHMARK SISTEM ETL")
    print("=" * 55)

    for item in summary:
        print(
            f"{item['metric']}: "
            f"{item['value']} {item['unit']}"
        )

    print("\nFile berhasil dibuat:")
    print(summary_file)
    print(chart_file)


if __name__ == "__main__":
    main()
