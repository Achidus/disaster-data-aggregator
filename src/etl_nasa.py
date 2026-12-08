#!/usr/bin/env python3
"""ETL NASA FIRMS: raw VIIRS CSV -> datasets/processed/nasa_hotspot_2024_2025.csv"""
from pathlib import Path
import sys
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = ROOT / "datasets" / "raw" / "nasa"
OUTPUT_DIR = ROOT / "datasets" / "processed"
OUTPUT_FILE = OUTPUT_DIR / "nasa_hotspot_2024_2025.csv"
INPUT_FILES = [
    RAW_DIR / "viirs-snpp_2024_Indonesia.csv",
    RAW_DIR / "viirs-snpp_2025_Indonesia.csv",
]
REQUIRED = ["latitude", "longitude", "acq_date"]
OPTIONAL = [
    "bright_ti4", "brightness", "scan", "track", "acq_time", "satellite",
    "instrument", "confidence", "version", "bright_ti5", "bright_t31",
    "frp", "daynight"
]

def load_file(path):
    if not path.exists():
        raise FileNotFoundError(f"File tidak ditemukan: {path}")
    df = pd.read_csv(path)
    df.columns = [str(c).strip().lower() for c in df.columns]
    aliases = {"lat": "latitude", "lon": "longitude", "long": "longitude",
               "date": "acq_date", "time": "acq_time"}
    df = df.rename(columns={c: aliases[c] for c in df.columns if c in aliases})
    missing = [c for c in REQUIRED if c not in df.columns]
    if missing:
        raise ValueError(f"Kolom wajib {missing} tidak ditemukan di {path.name}. Kolom tersedia: {list(df.columns)}")
    keep = REQUIRED + [c for c in OPTIONAL if c in df.columns]
    df = df[keep].copy()
    df["source"] = "NASA_FIRMS"
    df["source_file"] = path.name
    return df

def transform(df):
    df = df.copy()
    for col in ["latitude", "longitude", "frp", "brightness", "bright_ti4",
                "bright_ti5", "bright_t31", "scan", "track"]:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    df["event_date"] = pd.to_datetime(df["acq_date"], errors="coerce")
    df["year"] = df["event_date"].dt.year.astype("Int64")
    if "acq_time" in df.columns:
        raw_time = df["acq_time"].astype("string").str.replace(r"\.0$", "", regex=True)
        raw_time = raw_time.str.replace(r"\D", "", regex=True).str.zfill(4)
        valid = raw_time.str.len().eq(4)
        df["acq_time_utc"] = pd.NA
        df.loc[valid, "acq_time_utc"] = raw_time.loc[valid].str[:2] + ":" + raw_time.loc[valid].str[2:]
    else:
        df["acq_time_utc"] = pd.NA
    valid_coords = df["latitude"].between(-90, 90) & df["longitude"].between(-180, 180)
    df = df[valid_coords & df["event_date"].notna()].copy()
    if "confidence" in df.columns:
        df["confidence"] = df["confidence"].astype("string").str.strip().str.lower()
    first = ["source", "event_date", "year", "acq_time_utc", "latitude",
             "longitude", "frp", "confidence", "satellite", "instrument",
             "daynight", "source_file"]
    return df[[c for c in first if c in df.columns] +
              [c for c in df.columns if c not in first]]

def main():
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    raw = pd.concat([load_file(p) for p in INPUT_FILES], ignore_index=True)
    result = transform(raw)
    before = len(result)
    dedup_keys = [c for c in
                  ["event_date", "latitude", "longitude", "satellite", "instrument"]
                  if c in result.columns]
    result = result.drop_duplicates(subset=dedup_keys, keep="first")
    removed = before - len(result)
    result = result.sort_values(["event_date", "latitude", "longitude"]).reset_index(drop=True)
    result.to_csv(OUTPUT_FILE, index=False)
    print("ETL NASA FIRMS selesai.")
    print(f"Jumlah baris hasil: {len(result):,}")
    print(f"Duplikat dihapus: {removed:,}")
    print(f"Rentang tanggal: {result['event_date'].min()} sampai {result['event_date'].max()}")
    print("\nJumlah deteksi per tahun:")
    print(result.groupby("year").size().to_string())
    print(f"\nOutput: {OUTPUT_FILE}")

if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"ETL gagal: {exc}", file=sys.stderr)
        sys.exit(1)
