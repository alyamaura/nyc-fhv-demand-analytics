"""Mengunduh Taxi Zone Lookup resmi TLC ke lokasi ``paths.lookup_csv`` pada konfigurasi.

Jalankan di komputer Anda (butuh internet):  python scripts/download_lookup.py
Jika unduhan otomatis gagal, unduh manual dari halaman TLC:
https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page  (tautan 'Taxi Zone Lookup Table (CSV)')
lalu simpan sebagai data/raw/taxi_zone_lookup.csv
"""
import sys
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.utils import cfg_path, load_config  # noqa: E402

URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"


def main() -> int:
    cfg = load_config()
    dest = cfg_path(cfg, "lookup_csv")
    dest.parent.mkdir(parents=True, exist_ok=True)
    try:
        urllib.request.urlretrieve(URL, dest)
    except Exception as exc:  # noqa: BLE001
        print(f"Gagal mengunduh ({exc}). Unduh manual lalu simpan ke: {dest}")
        return 1
    header = dest.read_text(encoding="utf-8", errors="replace").splitlines()[0]
    print(f"Tersimpan: {dest}\nHeader: {header}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
