"""Memeriksa silver untuk SERAH TERIMA (Anggota A -> B dan C). Tanpa Spark (hanya metadata Parquet).

Keluaran: baris per bulan, jumlah file, ukuran, kolom wajib, keberadaan lookup, dan kecocokan dengan
cleaning_report.json bila ada. Semua anggota HARUS memperoleh 'Total baris silver' yang sama dengan yang dilaporkan A.
Contoh: python scripts/check_silver.py            (data penuh)
        python scripts/check_silver.py --profile dev
Kode keluar 0 = siap dipakai; 1 = ada masalah.
"""
import re
import sys
from pathlib import Path

import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.cli import parse_args  # noqa: E402
from src.utils import cfg_path, human_bytes, output_dir, processed_path, read_json  # noqa: E402

REQUIRED = ["provider", "pickup_ts", "dropoff_ts", "pu_loc", "do_loc", "trip_miles", "fare", "duration_min",
            "pickup_date", "pickup_hour", "pickup_dow", "is_weekend"]


def main() -> int:
    _, cfg = parse_args(__doc__)
    silver = Path(processed_path(cfg, "silver"))
    problems, warnings = [], []
    if not silver.exists():
        print(f"[GAGAL] Folder silver tidak ada: {silver}\n  Salin folder 'fhvhv_clean' dari Anggota A ke path tersebut "
              f"(struktur: {silver.name}/year=2026/month=1/*.parquet).")
        return 1

    per_month, n_files, total_bytes, cols = {}, 0, 0, None
    for f in silver.glob("year=*/month=*/*.parquet"):
        m = re.search(r"year=(\d+).*month=(\d+)", f.as_posix())
        key = (int(m.group(1)), int(m.group(2)))
        meta = pq.ParquetFile(f).metadata
        per_month[key] = per_month.get(key, 0) + meta.num_rows
        n_files += 1
        total_bytes += f.stat().st_size
        if cols is None:
            cols = set(pq.ParquetFile(f).schema_arrow.names) | {"year", "month"}
    if not per_month:
        print(f"[GAGAL] Tidak ada file Parquet di {silver} (harus berpola year=YYYY/month=M/*.parquet).")
        return 1

    total = sum(per_month.values())
    print(f"Silver: {silver}")
    for (y, mo), n in sorted(per_month.items()):
        print(f"  {y}-{mo:02d}: {n:>14,} baris")
    print(f"Total baris silver : {total:,}")
    print(f"File / ukuran      : {n_files} file / {human_bytes(total_bytes)}")

    missing_cols = [c for c in REQUIRED if c not in cols]
    if missing_cols:
        problems.append(f"kolom wajib hilang: {missing_cols}")
    expected = {int(m.split("-")[1]) for m in cfg["period"]["expected_months"]}
    present = {mo for (y, mo) in per_month if y == 2026}
    miss_m = sorted(expected - present)
    if miss_m:
        (warnings if cfg["profile"] != "default" else problems).append(f"bulan 2026 yang belum ada di silver: {miss_m}")
    if any(y == 0 for (y, _) in per_month):
        problems.append("ada partisi year=0 di silver (seharusnya sudah dibuang oleh cleaning)")
    lookup = cfg_path(cfg, "lookup_csv")
    if not lookup.exists():
        problems.append(f"Taxi Zone Lookup tidak ada: {lookup}")

    rep = read_json(output_dir(cfg, "metrics") / "cleaning_report.json")
    if rep:
        same = rep.get("rows_after_dedup") == total
        print(f"cleaning_report.json: rows_after_dedup={rep.get('rows_after_dedup'):,} -> "
              f"{'COCOK' if same else 'TIDAK COCOK'}")
        if not same:
            warnings.append("jumlah baris silver berbeda dari cleaning_report.json (salinan tidak lengkap atau laporan berasal dari run lain)")
    else:
        warnings.append("cleaning_report.json belum ada di outputs/metrics (git pull outputs milik A untuk perbandingan)")

    for w in warnings:
        print("[PERINGATAN]", w)
    for p in problems:
        print("[GAGAL]", p)
    print("\nHASIL:", "SILVER SIAP DIPAKAI" if not problems else "BELUM SIAP")
    return 0 if not problems else 1


if __name__ == "__main__":
    sys.exit(main())
