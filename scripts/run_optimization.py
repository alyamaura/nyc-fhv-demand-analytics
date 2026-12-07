"""Tahap 6: demonstrasi optimasi Spark (broadcast join, cache, partition pruning, coalesce).
Contoh: python scripts/run_optimization.py
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.cli import parse_args  # noqa: E402
from src.optimization import run_optimization  # noqa: E402
from src.spark_session import build_spark  # noqa: E402


def main() -> int:
    _, cfg = parse_args(__doc__)
    spark = build_spark(cfg, "NYC-06-Optimization")
    try:
        r = run_optimization(spark, cfg)
        for x in r["results"]:
            print(f"{x['technique']}: {x['before_sec']}s -> {x['after_sec']}s (x{x['speedup']})")
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
