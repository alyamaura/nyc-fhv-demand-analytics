"""Tahap 5B - K-Means untuk mengelompokkan zona pickup berdasarkan pola permintaan.

Fitur per zona berasal dari agregasi Spark; jumlah zona kecil (<= ~265), sehingga PCA dan plot aman di pandas.
Jumlah cluster dipilih dengan silhouette (dan elbow/WSSSE dilaporkan). Label cluster dibuat dengan aturan
heuristik berbasis nilai aktual dan HARUS ditinjau manual sebelum dipakai di laporan."""
from __future__ import annotations

from typing import Any, Dict, List

import pandas as pd
from pyspark.ml import Pipeline
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import PCA, StandardScaler, VectorAssembler
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src import visualization as viz
from src.batch_analytics import load_silver, load_zones
from src.utils import cfg_path, get_logger, save_table, time_it, to_small_pandas, update_metrics

log = get_logger("clustering")
FEATURES = ["log_total_trips", "avg_miles", "avg_fare", "share_weekend", "share_night",
            "share_morning_peak", "share_evening_peak"]


def build_zone_features(silver: DataFrame, zones: DataFrame, cfg: Dict[str, Any]) -> DataFrame:
    """Fitur agregat per zona pickup."""
    cl = cfg["cleaning"]
    n_hours = silver.select("pickup_date", "pickup_hour").distinct().count()
    in_set = lambda hrs: F.col("pickup_hour").isin(list(hrs))  # noqa: E731
    agg = (silver.groupBy("pu_loc").agg(
        F.count("*").alias("total_trips"),
        F.avg("trip_miles").alias("avg_miles"), F.avg("fare").alias("avg_fare"),
        F.avg(F.col("is_weekend").cast("double")).alias("share_weekend"),
        F.avg(in_set(cl["night_hours"]).cast("double")).alias("share_night"),
        F.avg(in_set(cl["morning_peak_hours"]).cast("double")).alias("share_morning_peak"),
        F.avg(in_set(cl["evening_peak_hours"]).cast("double")).alias("share_evening_peak")))
    out = (agg.filter(F.col("total_trips") >= int(cfg["kmeans"]["min_trips_per_zone"]))
           .withColumn("avg_trips_per_hour", F.round(F.col("total_trips") / F.lit(n_hours), 4))
           .withColumn("log_total_trips", F.log1p("total_trips"))
           .join(F.broadcast(zones), agg.pu_loc == zones.LocationID, "left").drop("LocationID", "service_zone"))
    return out


def _auto_label(profile: pd.DataFrame) -> Dict[int, str]:
    """Label heuristik: cluster ekstrem pada metrik tertentu diberi deskriptor; selain itu 'menengah'."""
    desc: Dict[int, List[str]] = {int(c): [] for c in profile["cluster"]}
    def mark(col, high, text):
        row = profile.loc[profile[col].idxmax() if high else profile[col].idxmin()]
        desc[int(row["cluster"])].append(text)
    mark("mean_total_trips", True, "permintaan tertinggi")
    mark("mean_total_trips", False, "permintaan terendah")
    mark("share_night", True, "dominan malam")
    mark("share_weekend", True, "condong akhir pekan")
    mark("avg_miles", True, "perjalanan terjauh")
    return {c: (", ".join(v) if v else "permintaan menengah/stabil") for c, v in desc.items()}


def run_clustering(spark: SparkSession, cfg: Dict[str, Any]) -> Dict[str, Any]:
    km = cfg["kmeans"]
    seed = int(cfg["project"]["random_seed"])
    silver = load_silver(spark, cfg)
    zones = load_zones(spark, cfg)
    zf = build_zone_features(silver, zones, cfg).cache()
    n_zones = zf.count()
    if n_zones < 4:
        raise ValueError(f"Hanya {n_zones} zona memenuhi min_trips_per_zone={km['min_trips_per_zone']}; turunkan ambangnya.")
    log.info("Zona untuk clustering: %d", n_zones)

    prep = Pipeline(stages=[VectorAssembler(inputCols=FEATURES, outputCol="features_raw"),
                            StandardScaler(inputCol="features_raw", outputCol="features", withMean=True, withStd=True)])
    prep_model = prep.fit(zf)
    scaled = prep_model.transform(zf).cache()
    evaluator = ClusteringEvaluator(featuresCol="features", predictionCol="cluster", metricName="silhouette",
                                    distanceMeasure="squaredEuclidean")
    k_rows = []
    k_hi = min(int(km["k_max"]), n_zones - 1)
    for k in range(int(km["k_min"]), k_hi + 1):
        m = KMeans(k=k, seed=seed, maxIter=int(km["max_iter"]), featuresCol="features", predictionCol="cluster").fit(scaled)
        k_rows.append({"k": k, "silhouette": round(evaluator.evaluate(m.transform(scaled)), 4),
                       "wssse": round(m.summary.trainingCost, 4)})
    sel = pd.DataFrame(k_rows)
    save_table(sel, cfg, "kmeans_k_selection")
    chosen = int(km["k"]) if km.get("k") else int(sel.sort_values("silhouette", ascending=False).iloc[0]["k"])
    viz.elbow_silhouette(sel, "kmeans_elbow_silhouette", cfg, chosen)

    final = KMeans(k=chosen, seed=seed, maxIter=int(km["max_iter"]), featuresCol="features", predictionCol="cluster")
    fm = Pipeline(stages=[final]).fit(scaled)
    pred = fm.transform(scaled)
    sil = round(evaluator.evaluate(pred), 4)
    pca = PCA(k=2, inputCol="features", outputCol="pca").fit(scaled)
    pca_df = pca.transform(pred)
    zc = to_small_pandas(pca_df.select("pu_loc", "Zone", "Borough", "cluster", "total_trips", "avg_trips_per_hour",
                                       *FEATURES[1:], F.col("pca")), max_rows=1000)
    zc["pc1"] = zc["pca"].apply(lambda v: float(v[0]))
    zc["pc2"] = zc["pca"].apply(lambda v: float(v[1]))
    zc = zc.drop(columns=["pca"])
    save_table(zc, cfg, "kmeans_zone_clusters")

    prof = (zc.groupby("cluster").agg(n_zones=("pu_loc", "count"), mean_total_trips=("total_trips", "mean"),
                                      mean_trips_per_hour=("avg_trips_per_hour", "mean"), avg_miles=("avg_miles", "mean"),
                                      avg_fare=("avg_fare", "mean"), share_weekend=("share_weekend", "mean"),
                                      share_night=("share_night", "mean"), share_morning_peak=("share_morning_peak", "mean"),
                                      share_evening_peak=("share_evening_peak", "mean")).reset_index().round(4))
    labels = _auto_label(prof)
    prof["label_heuristik"] = prof["cluster"].map(labels)
    top_examples = (zc.sort_values("total_trips", ascending=False).groupby("cluster").head(3)
                    .groupby("cluster")["Zone"].apply(lambda s: "; ".join(map(str, s))).rename("contoh_zona_teratas"))
    prof = prof.merge(top_examples, on="cluster", how="left")
    save_table(prof, cfg, "kmeans_cluster_profile")

    zc["label"] = zc["Zone"].astype(str)
    viz.scatter_groups(zc, "pc1", "pc2", "cluster",
                       f"PCA zona (varians dijelaskan: {sum(pca.explainedVariance.toArray()) * 100:.1f}%)",
                       "kmeans_pca_clusters", cfg, annotate="total_trips")
    model_dir = cfg_path(cfg, "models") / "kmeans_zones"
    prep_model.write().overwrite().save(str(model_dir / "prep"))
    fm.write().overwrite().save(str(model_dir / "kmeans"))

    report = {"n_zones": n_zones, "features": FEATURES, "k_selection": k_rows, "chosen_k": chosen,
              "chosen_by": "config" if km.get("k") else "silhouette tertinggi", "silhouette_final": sil,
              "pca_explained_variance": [round(float(x), 4) for x in pca.explainedVariance.toArray()],
              "cluster_sizes": prof[["cluster", "n_zones"]].to_dict(orient="records"),
              "labels_heuristik": {str(k): v for k, v in labels.items()},
              "label_warning": "Label dibuat otomatis dari nilai ekstrem profil; tinjau manual sebelum dimasukkan ke laporan.",
              "model_path": str(model_dir)}
    update_metrics(cfg, "kmeans_report", report)
    log.info("K-Means: k=%d silhouette=%.4f", chosen, sil)
    zf.unpersist(); scaled.unpersist()
    return report
