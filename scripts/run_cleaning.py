"""Tahap 2: cleaning (bronze -> silver) + laporan kualitas data.
Contoh: python scripts/run_cleaning.py
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.cli import parse_args  # noqa: E402
from src.data_cleaning import clean_data  # noqa: E402
from src.spark_session import build_spark  # noqa: E402


def main() -> int:
    _, cfg = parse_args(__doc__)
    spark = build_spark(cfg, "NYC-02-Cleaning")
    try:
        r = clean_data(spark, cfg)
        print(f"Sebelum: {r['rows_before']:,} | sesudah: {r['rows_after_dedup']:,} ({r['pct_retained']}%)")
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
