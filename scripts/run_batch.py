"""Tahap 3: batch analytics (silver -> tabel, gambar, gold).
Contoh: python scripts/run_batch.py
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.batch_analytics import run_batch  # noqa: E402
from src.cli import parse_args  # noqa: E402
from src.spark_session import build_spark  # noqa: E402


def main() -> int:
    _, cfg = parse_args(__doc__)
    spark = build_spark(cfg, "NYC-03-Batch")
    try:
        r = run_batch(spark, cfg)
        print(f"Selesai. Tabel: {len(r['tables_saved'])} | Gambar: {len(r['figures'])} | UDF tercepat: {r['udf_benchmark']['fastest']}")
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
