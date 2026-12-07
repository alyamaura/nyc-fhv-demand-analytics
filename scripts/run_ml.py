"""Tahap 5A: regresi MLlib (LinearRegression vs RandomForest) + tuning + simpan model terbaik.
Contoh: python scripts/run_ml.py [--profile dev|sample]
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.cli import parse_args  # noqa: E402
from src.model_training import run_training  # noqa: E402
from src.spark_session import build_spark  # noqa: E402


def main() -> int:
    _, cfg = parse_args(__doc__)
    spark = build_spark(cfg, "NYC-05b-ML")
    try:
        r = run_training(spark, cfg)
        print("Selesai. Ringkasan:", {k: v for k, v in r.items() if not isinstance(v, (list, dict))})
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
