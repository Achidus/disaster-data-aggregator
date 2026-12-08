"""
ETL BNPB Karhutla 2024-2025
Jalankan dari root proyek:
    python src/etl_bnpb.py

Input:
    datasets/raw/bnpb/jumlah-kejadian-bencana-menurut-provinsi-2024.xlsx
    datasets/raw/bnpb/jumlah-kejadian-bencana-menurut-provinsi-2025.xlsx

Output:
    datasets/processed/bnpb_karhutla_2024_2025.csv
"""
from pathlib import Path
import re
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[1]
INPUT_DIR = PROJECT_ROOT / "datasets" / "raw" / "bnpb"
OUTPUT_DIR = PROJECT_ROOT / "datasets" / "processed"

FILES = {
    2024: INPUT_DIR / "jumlah-kejadian-bencana-menurut-provinsi-2024.xlsx",
    2025: INPUT_DIR / "jumlah-kejadian-bencana-menurut-provinsi-2025.xlsx",
}

def clean_province(value):
    name = re.sub(r"\s+", " ", str(value).strip().upper())
    aliases = {"P A P U A": "PAPUA"}
    return aliases.get(name, name)

def transform_file(path, year):
    if not path.exists():
        raise FileNotFoundError(f"File input tidak ditemukan: {path}")

    # Berdasarkan pemeriksaan file sumber, data ada pada sheet kedua,
    # dengan header pada baris Excel ke-2 (header=1).
    df = pd.read_excel(path, sheet_name=1, header=1)
    df.columns = [str(col).strip() for col in df.columns]

    required = [
        "Kode Wilayah Provinsi", "Provinsi", "Latitude", "Longitude",
        "KEBAKARAN HUTAN DAN LAHAN",
    ]
    missing = [col for col in required if col not in df.columns]
    if missing:
        raise ValueError(f"Kolom wajib tidak ditemukan di {path.name}: {missing}")

    df["Provinsi"] = df["Provinsi"].map(clean_province)

    # Baris INDONESIA adalah total nasional, bukan provinsi; tidak
    # digabungkan dengan baris provinsi agar tidak terjadi hitung ganda.
    df = df[df["Provinsi"] != "INDONESIA"].copy()

    transformed = pd.DataFrame({
        "tahun": year,
        "kode_wilayah_provinsi": pd.to_numeric(
            df["Kode Wilayah Provinsi"], errors="coerce"
        ).astype("Int64"),
        "provinsi": df["Provinsi"],
        "latitude_provinsi": pd.to_numeric(df["Latitude"], errors="coerce"),
        "longitude_provinsi": pd.to_numeric(df["Longitude"], errors="coerce"),
        "jumlah_kejadian_karhutla": pd.to_numeric(
            df["KEBAKARAN HUTAN DAN LAHAN"], errors="coerce"
        ).fillna(0).astype(int),
        "sumber_data": "BNPB",
    })
    return transformed

def main():
    frames = [transform_file(path, year) for year, path in FILES.items()]
    result = pd.concat(frames, ignore_index=True)
    result = result.sort_values(
        ["tahun", "kode_wilayah_provinsi"], na_position="last"
    )
    result = result.drop_duplicates(
        subset=["tahun", "kode_wilayah_provinsi"], keep="first"
    )

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    output_file = OUTPUT_DIR / "bnpb_karhutla_2024_2025.csv"
    result.to_csv(output_file, index=False, encoding="utf-8-sig")

    print("ETL BNPB selesai.")
    print(f"Jumlah baris provinsi: {len(result)}")
    print(f"Total karhutla 2024: {result.loc[result.tahun == 2024, 'jumlah_kejadian_karhutla'].sum()}")
    print(f"Total karhutla 2025: {result.loc[result.tahun == 2025, 'jumlah_kejadian_karhutla'].sum()}")
    print(f"File output: {output_file}")

if __name__ == "__main__":
    main()
