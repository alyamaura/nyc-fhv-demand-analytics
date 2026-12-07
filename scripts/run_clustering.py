"""Tahap 5B: K-Means zona + silhouette + PCA.
Contoh: python scripts/run_clustering.py [--profile dev|sample]
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.cli import parse_args  # noqa: E402
from src.clustering import run_clustering  # noqa: E402
from src.spark_session import build_spark  # noqa: E402


def main() -> int:
    _, cfg = parse_args(__doc__)
    spark = build_spark(cfg, "NYC-05c-Clustering")
    try:
        r = run_clustering(spark, cfg)
        print("Selesai. Ringkasan:", {k: v for k, v in r.items() if not isinstance(v, (list, dict))})
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
