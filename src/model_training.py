"""Tahap 5A - Regresi terdistribusi dengan Spark MLlib: LinearRegression vs RandomForestRegressor,
tuning (ParamGridBuilder + TrainValidationSplit/CrossValidator), evaluasi RMSE/MAE/R2, dan penyimpanan model terbaik."""
from __future__ import annotations

from pathlib import Path
from typing import Any, Dict, List

import pandas as pd
from pyspark import StorageLevel
from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.regression import LinearRegression, RandomForestRegressor
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder, TrainValidationSplit
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src import visualization as viz
from src.feature_engineering import assert_no_leakage, build_feature_stages, target_column
from src.utils import (cfg_path, get_logger, processed_path, save_table, time_it, to_small_pandas, update_metrics)

log = get_logger("ml")


def load_feature_sample(spark: SparkSession, cfg: Dict[str, Any]) -> DataFrame:
    path = processed_path(cfg, "ml_features")
    if not Path(path).exists():
        raise FileNotFoundError(f"Fitur belum dibuat: {path}. Jalankan scripts/run_features.py lebih dulu.")
    return spark.read.parquet(str(path))


def _tuner(cfg: Dict[str, Any], pipeline: Pipeline, grid, label: str):
    ev = RegressionEvaluator(labelCol=label, predictionCol="prediction", metricName="rmse")
    common = dict(estimator=pipeline, estimatorParamMaps=grid, evaluator=ev,
                  parallelism=int(cfg["ml"]["parallelism"]), seed=int(cfg["project"]["random_seed"]))
    if cfg["ml"]["tuning"] == "cv":
        return CrossValidator(numFolds=int(cfg["ml"]["cv_folds"]), **common)
    return TrainValidationSplit(trainRatio=float(cfg["ml"]["tvs_train_ratio"]), **common)


def _metrics(pred: DataFrame, label: str) -> Dict[str, float]:
    out = {}
    for m in ("rmse", "mae", "r2"):
        out[m] = round(RegressionEvaluator(labelCol=label, predictionCol="prediction", metricName=m).evaluate(pred), 4)
    return out


def run_training(spark: SparkSession, cfg: Dict[str, Any]) -> Dict[str, Any]:
    """Melatih, menyetel, mengevaluasi, dan menyimpan model regresi terbaik."""
    assert_no_leakage(cfg)
    label = target_column(cfg)
    seed = int(cfg["project"]["random_seed"])
    df = load_feature_sample(spark, cfg)
    train, test = df.randomSplit([float(cfg["ml"]["train_ratio"]), 1 - float(cfg["ml"]["train_ratio"])], seed=seed)
    train = train.persist(StorageLevel.MEMORY_AND_DISK)
    test = test.persist(StorageLevel.MEMORY_AND_DISK)
    n_train, n_test = train.count(), test.count()
    log.info("Train=%s Test=%s | target=%s | tuning=%s", f"{n_train:,}", f"{n_test:,}", label, cfg["ml"]["tuning"])

    mean_y = train.agg(F.avg(label)).first()[0]
    baseline_rmse = test.agg(F.sqrt(F.avg((F.col(label) - F.lit(mean_y)) ** 2))).first()[0]

    feat_stages, feat_col = build_feature_stages(cfg)
    lr = LinearRegression(featuresCol=feat_col, labelCol=label, maxIter=50, standardization=False)
    rf = RandomForestRegressor(featuresCol=feat_col, labelCol=label, seed=seed, maxBins=32)
    grids = {
        "LinearRegression": (lr, ParamGridBuilder().addGrid(lr.regParam, cfg["ml"]["lr_reg_param"])
                             .addGrid(lr.elasticNetParam, cfg["ml"]["lr_elastic_net"]).build()),
        "RandomForestRegressor": (rf, ParamGridBuilder().addGrid(rf.numTrees, cfg["ml"]["rf_num_trees"])
                                  .addGrid(rf.maxDepth, cfg["ml"]["rf_max_depth"]).build()),
    }
    rows: List[Dict[str, Any]] = []
    fitted = {}
    for name, (est, grid) in grids.items():
        pipe = Pipeline(stages=feat_stages + [est])
        tuner = _tuner(cfg, pipe, grid, label)
        model, sec = time_it(lambda t=tuner: t.fit(train))
        pred = model.transform(test)
        met = _metrics(pred, label)
        best_stage = model.bestModel.stages[-1]
        params = ({"regParam": best_stage.getRegParam(), "elasticNetParam": best_stage.getElasticNetParam()}
                  if name == "LinearRegression" else
                  {"numTrees": best_stage.getNumTrees, "maxDepth": best_stage.getOrDefault("maxDepth")})
        val_metrics = [round(x, 4) for x in (model.validationMetrics if hasattr(model, "validationMetrics") else model.avgMetrics)]
        rows.append({"model": name, "n_param_combinations": len(grid), "train_sec": sec, "best_params": str(params),
                     "validation_rmse_all_combos": str(val_metrics), "test_rmse": met["rmse"], "test_mae": met["mae"],
                     "test_r2": met["r2"]})
        fitted[name] = (model, pred)
        log.info("%s: RMSE=%.4f MAE=%.4f R2=%.4f (%.1fs)", name, met["rmse"], met["mae"], met["r2"], sec)

    comp = pd.DataFrame(rows)
    save_table(comp, cfg, "ml_regression_comparison")
    best_name = comp.sort_values("test_rmse").iloc[0]["model"]
    best_model, best_pred = fitted[best_name]
    model_dir = cfg_path(cfg, "models") / f"best_regression_{cfg['ml']['target']}"
    best_model.bestModel.write().overwrite().save(str(model_dir))

    plot_n = int(cfg["ml"]["max_predictions_plot"])
    sample_pdf = to_small_pandas(best_pred.select(label, "prediction").limit(plot_n), max_rows=plot_n)
    viz.pred_vs_actual(sample_pdf, label, "prediction", f"{best_name}: prediksi vs aktual ({label})", "ml_pred_vs_actual", cfg)
    save_table(comp[["model", "test_rmse", "test_mae", "test_r2"]], cfg, "ml_regression_metrics")

    report = {"target": cfg["ml"]["target"], "label_column": label, "n_train": n_train, "n_test": n_test,
              "baseline_rmse_predict_mean": round(baseline_rmse, 4), "models": rows, "best_model": best_name,
              "best_model_path": str(model_dir), "features": [c for c in ["pu_loc", "do_loc", "provider", "pickup_hour",
                                                                          "pickup_dow", "trip_miles", "is_weekend"]],
              "leakage_note": "Fitur hasil perjalanan (tarif/pembayaran/durasi aktual) dikecualikan; trip_miles diasumsikan "
                              "sebagai proksi jarak rute yang diketahui saat pemesanan.",
              "tuning": cfg["ml"]["tuning"]}
    update_metrics(cfg, "ml_regression_report", report)
    train.unpersist(); test.unpersist()
    return report
