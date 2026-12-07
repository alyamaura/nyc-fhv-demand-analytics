"""Tahap 4: simulasi Structured Streaming dari data asli (file source).
Contoh: python scripts/run_streaming.py
Hasil per micro-batch dicetak di konsol; ringkasan di outputs/tables/streaming_*.csv
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.cli import parse_args  # noqa: E402
from src.spark_session import build_spark  # noqa: E402
from src.streaming import run_streaming  # noqa: E402


def main() -> int:
    _, cfg = parse_args(__doc__)
    spark = build_spark(cfg, "NYC-04-Streaming")
    try:
        r = run_streaming(spark, cfg)
        print(f"Micro-batch: {r['n_micro_batches']} (>=3: {r['meets_3_batches']}) | spike: {r['n_spikes']} | zona naik: {r['n_rising']}")
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
