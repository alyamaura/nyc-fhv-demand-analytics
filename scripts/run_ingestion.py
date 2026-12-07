"""Tahap 1: ingestion (raw Parquet -> bronze terpartisi year/month).
Contoh: python scripts/run_ingestion.py            (data penuh)
        python scripts/run_ingestion.py --profile dev
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.cli import parse_args  # noqa: E402
from src.data_ingestion import run_ingestion  # noqa: E402
from src.spark_session import build_spark  # noqa: E402


def main() -> int:
    _, cfg = parse_args(__doc__)
    spark = build_spark(cfg, "NYC-01-Ingestion")
    try:
        report = run_ingestion(spark, cfg)
        print(f"Total baris (metadata): {report['total_rows_raw_metadata']:,} | ukuran mentah: {report['raw_size_human']}")
        print(f"Memenuhi >=5 juta baris: {report['meets_min_rows']} | >=1 GB: {report['meets_min_gb']}")
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
