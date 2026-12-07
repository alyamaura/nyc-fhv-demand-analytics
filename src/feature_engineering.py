"""Rekayasa fitur untuk regresi MLlib: pemilihan kolom, penjagaan target leakage, sampel pelatihan, dan
pipeline transformer (StringIndexer -> OneHotEncoder -> Bucketizer -> VectorAssembler -> StandardScaler)."""
from __future__ import annotations

import shutil
from pathlib import Path
from typing import Any, Dict, List, Tuple

from pyspark.ml.feature import (Bucketizer, OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler)
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.batch_analytics import load_silver
from src.utils import get_logger, processed_path, save_table, time_it, update_metrics
import pandas as pd

log = get_logger("features")

CATEGORICAL = ["pu_loc", "do_loc", "provider", "pickup_hour", "pickup_dow"]
NUMERIC = ["trip_miles"]
FORBIDDEN = {  # kolom yang BERISI informasi hasil perjalanan -> dilarang sebagai fitur untuk target terkait
    "base_passenger_fare": {"fare", "fare_per_mile", "driver_pay", "tips", "tolls", "duration_sec", "duration_min",
                            "trip_time_sec", "dropoff_ts"},
    "duration_min": {"fare", "fare_per_mile", "driver_pay", "tips", "tolls", "duration_sec", "duration_min",
                     "trip_time_sec", "dropoff_ts"},
}
TARGET_COLUMN = {"base_passenger_fare": "fare", "duration_min": "duration_min"}


def target_column(cfg: Dict[str, Any]) -> str:
    """Nama kolom silver untuk target yang dipilih di ``ml.target``."""
    t = cfg["ml"]["target"]
    if t not in TARGET_COLUMN:
        raise ValueError(f"ml.target '{t}' tidak didukung. Pilihan: {list(TARGET_COLUMN)}")
    return TARGET_COLUMN[t]


def feature_columns() -> List[str]:
    return CATEGORICAL + NUMERIC + ["is_weekend_i"]


def assert_no_leakage(cfg: Dict[str, Any], features: List[str] = None) -> None:
    """Gagal bila ada fitur terlarang untuk target yang dipilih (pagar target leakage)."""
    features = features or feature_columns()
    bad = FORBIDDEN[cfg["ml"]["target"]].intersection(features)
    if bad:
        raise ValueError(f"TARGET LEAKAGE: fitur {sorted(bad)} tidak boleh dipakai untuk target {cfg['ml']['target']}")


def build_feature_frame(silver: DataFrame, cfg: Dict[str, Any]) -> DataFrame:
    """Kolom fitur + target. ID zona/jam/hari dijadikan string agar diperlakukan sebagai kategori."""
    assert_no_leakage(cfg)
    tcol = target_column(cfg)
    cols = [F.col("pu_loc").cast("string").alias("pu_loc"), F.col("do_loc").cast("string").alias("do_loc"),
            F.col("provider").cast("string").alias("provider"),
            F.col("pickup_hour").cast("string").alias("pickup_hour"), F.col("pickup_dow").cast("string").alias("pickup_dow"),
            F.col("trip_miles").cast("double").alias("trip_miles"),
            F.col("is_weekend").cast("int").alias("is_weekend_i"),
            F.col(tcol).cast("double").alias(tcol)]
    return silver.select(*cols).dropna()


def write_feature_sample(spark: SparkSession, cfg: Dict[str, Any]) -> Dict[str, Any]:
    """Mengambil sampel acak sesuai ``ml.target_rows`` dan menyimpannya sebagai Parquet fitur."""
    silver = load_silver(spark, cfg)
    total = silver.count()
    target_rows = int(cfg["ml"]["target_rows"])
    frac = min(1.0, target_rows / max(total, 1))
    feats = build_feature_frame(silver, cfg)
    if frac < 1.0:
        feats = feats.sample(False, frac, seed=int(cfg["project"]["random_seed"]))
    out = processed_path(cfg, "ml_features")
    if Path(out).exists():
        shutil.rmtree(out)
    Path(out).parent.mkdir(parents=True, exist_ok=True)
    _, sec = time_it(lambda: feats.repartition(8).write.mode("overwrite").parquet(str(out)))
    n = spark.read.parquet(str(out)).count()
    report = {"silver_rows": total, "sample_fraction": round(frac, 6), "sample_rows": n, "target": cfg["ml"]["target"],
              "target_column": target_column(cfg), "features": feature_columns(), "write_sec": sec,
              "leakage_guard": f"fitur terlarang untuk target ini: {sorted(FORBIDDEN[cfg['ml']['target']])}",
              "path": str(out),
              "note": "Sampel acak sederhana; pelatihan memakai sampel karena keterbatasan RAM 16 GB (dijelaskan di laporan)."}
    update_metrics(cfg, "features_report", report)
    log.info("Sampel fitur: %s dari %s baris (%.3f%%)", f"{n:,}", f"{total:,}", 100 * frac)
    return report


def build_feature_stages(cfg: Dict[str, Any]) -> Tuple[list, str]:
    """Stage transformer fitur. Mengembalikan (stages, nama kolom fitur akhir)."""
    stages: list = []
    idx_cols = [f"{c}_idx" for c in CATEGORICAL]
    for c in CATEGORICAL:
        stages.append(StringIndexer(inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep"))
    splits = [float(x) for x in cfg["batch"]["distance_buckets"]]
    stages.append(Bucketizer(splits=splits, inputCol="trip_miles", outputCol="miles_bucket", handleInvalid="keep"))
    ohe_in = idx_cols + ["miles_bucket"]
    stages.append(OneHotEncoder(inputCols=ohe_in, outputCols=[f"{c}_ohe" for c in ohe_in], handleInvalid="keep"))
    stages.append(VectorAssembler(inputCols=NUMERIC, outputCol="num_raw"))
    stages.append(StandardScaler(inputCol="num_raw", outputCol="num_scaled", withMean=False, withStd=True))
    stages.append(VectorAssembler(inputCols=[f"{c}_ohe" for c in ohe_in] + ["num_scaled", "is_weekend_i"],
                                  outputCol="features"))
    return stages, "features"
