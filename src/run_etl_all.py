#!/usr/bin/env python3
"""
Orkestrator ETL awal untuk Disaster Data Aggregator.

Menjalankan ETL sumber secara berurutan:
  1. NASA FIRMS
  2. BNPB
  3. BMKG

Setelah semua ETL berhasil, script memvalidasi file keluaran dan
membuat dataset_manifest.json. Dataset sumber tetap terpisah karena
granularitas dan unit analisisnya berbeda.

Jalankan dari root proyek:
  python src/run_etl_all.py
"""

from pathlib import Path
import json
import subprocess
import sys
from datetime import datetime, timezone

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
PROCESSED = ROOT / "datasets" / "processed"

PIPELINES = [
    {
        "name": "NASA FIRMS",
        "script": SRC / "etl_nasa.py",
        "output": PROCESSED / "nasa_hotspot_2024_2025.csv",
        "date_column": "event_date",
        "description": "Deteksi hotspot satelit pada tingkat observasi/titik.",
    },
    {
        "name": "BNPB",
        "script": SRC / "etl_bnpb.py",
        "output": PROCESSED / "bnpb_karhutla_2024_2025.csv",
        "date_column": None,
        "description": "Rekap kejadian karhutla pada tingkat provinsi dan tahun.",
    },
    {
        "name": "BMKG",
        "script": SRC / "etl_bmkg.py",
        "output": PROCESSED / "bmkg_96615_2025.csv",
        "date_column": "period",
        "description": "Pengamatan iklim bulanan pada tingkat stasiun.",
    },
]


def run_pipeline(item):
    script_path = item["script"]
    if not script_path.exists():
        raise FileNotFoundError(f"Script tidak ditemukan: {script_path}")

    print(f"\n{'=' * 65}")
    print(f"Menjalankan ETL: {item['name']}")
    print(f"{'=' * 65}")

    result = subprocess.run(
        [sys.executable, str(script_path)],
        cwd=ROOT,
        text=True,
        capture_output=True,
    )

    if result.stdout:
        print(result.stdout)
    if result.returncode != 0:
        if result.stderr:
            print(result.stderr, file=sys.stderr)
        raise RuntimeError(f"ETL {item['name']} gagal.")

    if not item["output"].exists():
        raise FileNotFoundError(
            f"ETL {item['name']} selesai tetapi file output tidak ditemukan: "
            f"{item['output']}"
        )


def inspect_csv(item):
    path = item["output"]
    df = pd.read_csv(path)

    info = {
        "source": item["name"],
        "file": str(path.relative_to(ROOT)),
        "description": item["description"],
        "row_count": int(len(df)),
        "column_count": int(len(df.columns)),
        "columns": [str(c) for c in df.columns],
        "file_size_bytes": int(path.stat().st_size),
    }

    date_col = item["date_column"]
    if date_col and date_col in df.columns and not df.empty:
        dates = pd.to_datetime(df[date_col], errors="coerce")
        valid_dates = dates.dropna()
        if not valid_dates.empty:
            info["period_start"] = str(valid_dates.min())
            info["period_end"] = str(valid_dates.max())

    # Ringkasan berdasarkan tahun jika tersedia.
    if "year" in df.columns:
        years = (
            pd.to_numeric(df["year"], errors="coerce")
            .dropna()
            .astype(int)
            .value_counts()
            .sort_index()
        )
        info["rows_per_year"] = {
            str(year): int(count) for year, count in years.items()
        }

    return info


def main():
    PROCESSED.mkdir(parents=True, exist_ok=True)

    # Jalankan semua ETL. Jika satu sumber gagal, hentikan agar status tidak menyesatkan.
    for item in PIPELINES:
        run_pipeline(item)

    datasets = [inspect_csv(item) for item in PIPELINES]

    manifest = {
        "project": "Disaster Data Aggregator",
        "created_at_utc": datetime.now(timezone.utc).isoformat(),
        "status": "success",
        "integration_note": (
            "Dataset disimpan terpisah. NASA berisi deteksi hotspot, "
            "BNPB berisi rekap kejadian provinsi-tahun, dan BMKG berisi "
            "pengamatan iklim bulanan per stasiun. Jangan menggabungkan "
            "baris secara langsung karena granularitas dan unit analisis berbeda."
        ),
        "datasets": datasets,
    }

    output = PROCESSED / "dataset_manifest.json"
    output.write_text(json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8")

    print(f"\n{'=' * 65}")
    print("ORKESTRASI ETL SELESAI")
    print(f"{'=' * 65}")
    for item in datasets:
        print(
            f"{item['source']}: {item['row_count']:,} baris, "
            f"{item['column_count']} kolom"
        )
    print(f"\nManifest: {output}")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"\nORKESTRASI GAGAL: {exc}", file=sys.stderr)
        sys.exit(1)
