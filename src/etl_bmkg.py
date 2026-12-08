#!/usr/bin/env python3
"""
ETL BMKG Data Iklim Bulanan.

Contoh input:
  datasets/raw/bmkg/96615/DataIklimBulanan_2025-01_2025-12.xlsx

Output:
  datasets/processed/bmkg_96615_2025.csv

Jalankan dari root proyek:
  python src/etl_bmkg.py
"""

from pathlib import Path
import re
import sys
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
INPUT_DIR = ROOT / "datasets" / "raw" / "bmkg" / "96615"
OUTPUT_DIR = ROOT / "datasets" / "processed"
OUTPUT_FILE = OUTPUT_DIR / "bmkg_96615_2025.csv"

# Kolom numerik BMKG. Kode 8888 dan 9999 bukan nilai pengukuran.
NUMERIC_COLUMNS = [
    "rainfall", "wind_speed", "wind_avg", "hum_avg", "sunshine",
    "temp_max", "temp_min", "temp_avg",
]

RENAME_COLUMNS = {
    "wind_dir": "wind_direction_at_max_speed",
    "wind_dir_car": "prevailing_wind_direction",
    "rainfall": "rainfall_mm",
    "wind_speed": "wind_speed_max_ms",
    "wind_avg": "wind_speed_avg_ms",
    "hum_avg": "relative_humidity_avg_pct",
    "sunshine": "sunshine_duration_avg_hours",
    "temp_max": "temperature_max_c",
    "temp_min": "temperature_min_c",
    "temp_avg": "temperature_avg_c",
}


def read_station_metadata(path: Path) -> dict:
    """Membaca metadata stasiun dari bagian atas workbook BMKG."""
    meta = pd.read_excel(path, sheet_name=0, header=None, nrows=5)
    values = {}
    for _, row in meta.iterrows():
        # Format file BMKG: kolom B berisi label, kolom D berisi nilai.
        cells = [str(v).strip() for v in row.tolist() if pd.notna(v)]
        if len(cells) >= 2:
            label = cells[0].replace(":", "").strip().upper()
            value = cells[-1].replace(":", "").strip()
            values[label] = value

    def get_value(*labels, default=None):
        for label in labels:
            if label in values:
                return values[label]
        return default

    station_id = get_value("ID WMO", default="96615")
    station_name = get_value("NAMA STASIUN", default="Stasiun Meteorologi Rahadi Oesman")
    latitude = get_value("LINTANG", default="-1.80000")
    longitude = get_value("BUJUR", default="109.97000")
    elevation = get_value("ELEVASI", default="9 Meter")

    return {
        "station_id": str(station_id),
        "station_name": station_name,
        "province": "Kalimantan Barat",
        "district": "Kabupaten Ketapang",
        "latitude": pd.to_numeric(latitude, errors="coerce"),
        "longitude": pd.to_numeric(longitude, errors="coerce"),
        "elevation_m": pd.to_numeric(
            re.sub(r"[^0-9.-]", "", str(elevation)), errors="coerce"
        ),
        "source": "BMKG Data Online",
    }


def read_monthly_table(path: Path) -> pd.DataFrame:
    """Header data BMKG berada pada baris Excel ke-7 (header=6)."""
    xls = pd.ExcelFile(path)
    sheet = xls.sheet_names[0]
    df = pd.read_excel(path, sheet_name=sheet, header=6)

    # Hilangkan baris keterangan setelah tabel data.
    if "Periode" not in df.columns:
        raise ValueError(
            f"Kolom 'Periode' tidak ditemukan di {path.name}. "
            f"Kolom terdeteksi: {list(df.columns)}"
        )

    df = df[df["Periode"].notna()].copy()
    df["Periode"] = df["Periode"].astype(str).str.strip()
    df = df[df["Periode"].str.match(r"^\d{4}-\d{2}$", na=False)]

    if df.empty:
        raise ValueError(f"Tidak ada baris periode bulanan yang valid di {path.name}")

    return df


def transform(path: Path) -> pd.DataFrame:
    metadata = read_station_metadata(path)
    df = read_monthly_table(path)

    # Ubah kode BMKG 8888/9999 menjadi nilai kosong, bukan angka pengukuran.
    for col in NUMERIC_COLUMNS:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
            df[col] = df[col].replace([8888, 9999], pd.NA)

    df["period"] = pd.PeriodIndex(df["Periode"], freq="M").astype(str)
    df["year"] = pd.PeriodIndex(df["Periode"], freq="M").year
    df["month"] = pd.PeriodIndex(df["Periode"], freq="M").month

    # Pertahankan kolom arah mata angin sebagai kategori/string.
    for col in ["wind_dir", "wind_dir_car"]:
        if col in df.columns:
            df[col] = df[col].astype("string").str.strip()
            df[col] = df[col].replace({"": pd.NA, "8888": pd.NA, "9999": pd.NA})

    df = df.rename(columns=RENAME_COLUMNS)

    for key, value in metadata.items():
        df[key] = value

    df["source_file"] = path.name

    # Susun kolom identitas dan waktu di depan; kolom tambahan tetap dipertahankan.
    first = [
        "source", "station_id", "station_name", "province", "district",
        "latitude", "longitude", "elevation_m", "period", "year", "month",
        "temperature_avg_c", "relative_humidity_avg_pct", "rainfall_mm",
        "wind_speed_avg_ms", "prevailing_wind_direction",
        "wind_direction_at_max_speed", "wind_speed_max_ms",
        "sunshine_duration_avg_hours", "temperature_max_c",
        "temperature_min_c", "source_file",
    ]
    first = [c for c in first if c in df.columns]
    remaining = [c for c in df.columns if c not in first and c != "Periode"]
    return df[first + remaining].reset_index(drop=True)


def main():
    if not INPUT_DIR.exists():
        raise FileNotFoundError(
            f"Folder input belum ada: {INPUT_DIR}\n"
            "Buat folder tersebut dan letakkan file Excel BMKG di dalamnya."
        )

    files = sorted(INPUT_DIR.glob("*.xlsx"))
    if not files:
        raise FileNotFoundError(f"Tidak ada file .xlsx di {INPUT_DIR}")

    frames = [transform(path) for path in files]
    result = pd.concat(frames, ignore_index=True)

    # Hapus hanya baris identik sepenuhnya agar observasi berbeda tidak terhapus.
    before = len(result)
    result = result.drop_duplicates(keep="first")
    removed = before - len(result)

    result = result.sort_values(["station_id", "period"]).reset_index(drop=True)
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    result.to_csv(OUTPUT_FILE, index=False)

    print("ETL BMKG selesai.")
    print(f"File Excel diproses : {len(files)}")
    print(f"Jumlah baris        : {len(result)}")
    print(f"Duplikat identik    : {removed}")
    print(f"Stasiun             : {', '.join(result['station_id'].astype(str).unique())}")
    print(f"Periode             : {result['period'].min()} s.d. {result['period'].max()}")
    print("\nKolom hasil:")
    print(", ".join(result.columns))
    print(f"\nOutput: {OUTPUT_FILE}")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"ETL BMKG gagal: {exc}", file=sys.stderr)
        sys.exit(1)
