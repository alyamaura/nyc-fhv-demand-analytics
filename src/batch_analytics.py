"""Tahap 3 - Batch analytics (silver -> gold + tabel + gambar) dengan DataFrame API dan Spark SQL.

Mencakup: join (broadcast), pivot, Window Function, Spark SQL, UDF vs Pandas UDF vs built-in,
dan ``explain()``. Semua hasil dihitung oleh Spark; ``toPandas`` hanya untuk tabel agregat kecil.
"""
from __future__ import annotations

from pathlib import Path
from typing import Any, Dict, List

import numpy as np
import pandas as pd
from pyspark.ml.feature import Bucketizer
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from src import visualization as viz
from src.data_cleaning import load_lookup
from src.utils import (cfg_path, explain_to_string, get_logger, processed_path, save_table, save_text,
                       time_it, to_small_pandas, update_metrics)

log = get_logger("batch")
DOW_LABELS = {1: "Senin", 2: "Selasa", 3: "Rabu", 4: "Kamis", 5: "Jumat", 6: "Sabtu", 7: "Minggu"}


# --------------------------------------------------------------------------- input
def load_silver(spark: SparkSession, cfg: Dict[str, Any]) -> DataFrame:
    path = processed_path(cfg, "silver")
    if not Path(path).exists():
        raise FileNotFoundError(f"Silver belum ada: {path}. Jalankan cleaning lebih dulu.")
    return spark.read.parquet(str(path))


def load_zones(spark: SparkSession, cfg: Dict[str, Any]) -> DataFrame:
    zones = load_lookup(spark, cfg)
    if zones is None:
        raise FileNotFoundError("Taxi Zone Lookup wajib untuk join zona. Jalankan: python scripts/download_lookup.py")
    return zones


# --------------------------------------------------------------------------- pertanyaan bisnis
def zone_counts(trips: DataFrame, zones: DataFrame) -> DataFrame:
    """Agregat per zona pickup (JOIN broadcast dengan lookup)."""
    return (trips.join(F.broadcast(zones), trips.pu_loc == zones.LocationID, "left")
            .groupBy("pu_loc", "Zone", "Borough")
            .agg(F.count("*").alias("trips"),
                 F.round(F.avg("fare"), 2).alias("avg_fare"),
                 F.round(F.avg("trip_miles"), 2).alias("avg_miles"),
                 F.round(F.avg("duration_min"), 2).alias("avg_duration_min")))


def q1_top_zones(zc: DataFrame, n: int) -> DataFrame:
    return zc.orderBy(F.desc("trips")).limit(n)


def q1b_rank_in_borough(zc: DataFrame, top: int = 3) -> DataFrame:
    """WINDOW FUNCTION: peringkat zona di dalam setiap borough."""
    w = Window.partitionBy("Borough").orderBy(F.desc("trips"))
    return (zc.withColumn("rank_in_borough", F.dense_rank().over(w))
              .filter(F.col("rank_in_borough") <= top).orderBy("Borough", "rank_in_borough"))


def q2_hour_by_dow(trips: DataFrame) -> DataFrame:
    """PIVOT: jumlah perjalanan per jam (baris) x hari (kolom)."""
    return (trips.groupBy("pickup_hour").pivot("pickup_dow", [1, 2, 3, 4, 5, 6, 7]).count()
            .na.fill(0).orderBy("pickup_hour"))


def q3_provider(trips: DataFrame) -> DataFrame:
    aggs = [F.count("*").alias("trips"),
            F.round(F.avg("trip_miles"), 3).alias("avg_miles"),
            F.round(F.avg("duration_min"), 3).alias("avg_duration_min"),
            F.round(F.avg("fare"), 3).alias("avg_fare"),
            F.round(F.sum("fare") / F.sum("trip_miles"), 3).alias("fare_per_mile")]
    if "driver_pay" in trips.columns:
        aggs.append(F.round(F.avg("driver_pay"), 3).alias("avg_driver_pay"))
    return trips.groupBy("provider").agg(*aggs).orderBy(F.desc("trips"))


def q3b_provider_hourly(trips: DataFrame) -> DataFrame:
    return trips.groupBy("provider", "pickup_hour").count().orderBy("provider", "pickup_hour")


def q4_distribution_by_borough(trips: DataFrame, zones: DataFrame) -> DataFrame:
    """Distribusi durasi dan jarak per borough pickup (persentil aproksimasi)."""
    j = trips.join(F.broadcast(zones), trips.pu_loc == zones.LocationID, "left")
    aggs = [F.count("*").alias("trips")]
    for col, tag in (("duration_min", "dur"), ("trip_miles", "miles")):
        aggs.append(F.round(F.avg(col), 2).alias(f"{tag}_mean"))
        for q in (0.25, 0.5, 0.75, 0.95):
            aggs.append(F.round(F.percentile_approx(col, q), 2).alias(f"{tag}_p{int(q * 100)}"))
    return j.groupBy("Borough").agg(*aggs).orderBy(F.desc("trips"))


def q5_distance_fare(trips: DataFrame, splits: List[float]):
    """Hubungan jarak-tarif: korelasi, kemiringan regresi sederhana, dan tarif per bucket jarak."""
    stats = trips.agg(
        F.corr("trip_miles", "fare").alias("corr_miles_fare"),
        F.corr("duration_min", "fare").alias("corr_duration_fare"),
        (F.covar_samp("trip_miles", "fare") / F.var_samp("trip_miles")).alias("slope_fare_per_mile"),
        F.avg("fare").alias("mean_fare"), F.avg("trip_miles").alias("mean_miles"))
    bucketed = Bucketizer(splits=[float(s) for s in splits], inputCol="trip_miles", outputCol="dist_bucket",
                          handleInvalid="keep").transform(trips)
    by_bucket = (bucketed.groupBy("dist_bucket")
                 .agg(F.count("*").alias("trips"), F.round(F.avg("fare"), 2).alias("avg_fare"),
                      F.round(F.avg("duration_min"), 2).alias("avg_duration_min"),
                      F.round(F.avg("fare_per_mile"), 2).alias("avg_fare_per_mile"))
                 .orderBy("dist_bucket"))
    return stats, by_bucket


def q6_weekday_weekend(trips: DataFrame) -> DataFrame:
    """Rata-rata perjalanan per HARI untuk tiap jam, weekday vs weekend (dinormalisasi jumlah hari)."""
    days = trips.groupBy("is_weekend").agg(F.countDistinct("pickup_date").alias("n_days"))
    hourly = trips.groupBy("is_weekend", "pickup_hour").count()
    return (hourly.join(days, "is_weekend")
            .withColumn("avg_trips_per_day", F.round(F.col("count") / F.col("n_days"), 2))
            .select("is_weekend", "pickup_hour", "count", "n_days", "avg_trips_per_day")
            .orderBy("is_weekend", "pickup_hour"))


def q7_zone_spikes(trips: DataFrame, zones: DataFrame, z_thr: float, min_trips: int, top: int = 50) -> DataFrame:
    """WINDOW FUNCTION: lonjakan permintaan = jumlah perjalanan slot (zona, tanggal, jam) dengan z-score
    tinggi relatif terhadap distribusi slot zona yang sama. Hanya slot yang memiliki >= 1 perjalanan."""
    slot = trips.groupBy("pu_loc", "pickup_date", "pickup_hour").agg(F.count("*").alias("trips"))
    w = Window.partitionBy("pu_loc")
    z = (slot.withColumn("zone_mean", F.avg("trips").over(w))
             .withColumn("zone_std", F.stddev_pop("trips").over(w))
             .withColumn("zscore", F.when(F.col("zone_std") > 0, (F.col("trips") - F.col("zone_mean")) / F.col("zone_std"))))
    return (z.filter((F.col("zscore") >= z_thr) & (F.col("trips") >= min_trips))
             .join(F.broadcast(zones), z.pu_loc == zones.LocationID, "left")
             .select("pu_loc", "Zone", "Borough", "pickup_date", "pickup_hour", "trips",
                     F.round("zone_mean", 2).alias("zone_mean"), F.round("zscore", 2).alias("zscore"))
             .orderBy(F.desc("zscore")).limit(top))


def q8_daily_trend(trips: DataFrame) -> DataFrame:
    """WINDOW FUNCTION: tren harian + rata-rata bergerak 7 hari (rowsBetween)."""
    daily = trips.groupBy("pickup_date").agg(F.count("*").alias("trips"))
    w = Window.orderBy("pickup_date").rowsBetween(-6, 0)
    return daily.withColumn("trips_ma7", F.round(F.avg("trips").over(w), 1)).orderBy("pickup_date")


# --------------------------------------------------------------------------- Spark SQL
def sql_queries(spark: SparkSession, trips: DataFrame, zones: DataFrame, cfg: Dict[str, Any]) -> Dict[str, Any]:
    """Versi Spark SQL (temp view) dari analisis zona; hasil dicocokkan dengan versi DataFrame."""
    trips.createOrReplaceTempView("trips")
    zones.createOrReplaceTempView("zones")
    q_rank = spark.sql("""
        SELECT Borough, Zone, trips, RANK() OVER (PARTITION BY Borough ORDER BY trips DESC) AS rank_in_borough
        FROM (SELECT z.Borough, z.Zone, COUNT(*) AS trips
              FROM trips t JOIN zones z ON t.pu_loc = z.LocationID
              GROUP BY z.Borough, z.Zone) s
    """).filter("rank_in_borough <= 3").orderBy("Borough", "rank_in_borough")
    q_share = spark.sql("""
        SELECT is_weekend, COUNT(*) AS trips, ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS pct_trips,
               ROUND(AVG(fare), 2) AS avg_fare, ROUND(AVG(trip_miles), 2) AS avg_miles
        FROM trips GROUP BY is_weekend ORDER BY is_weekend
    """)
    p_rank = to_small_pandas(q_rank)
    p_share = to_small_pandas(q_share)
    save_table(p_rank, cfg, "sql_top3_zones_per_borough")
    save_table(p_share, cfg, "sql_weekday_weekend_share")
    save_text(cfg, "explain_sql_zone_rank.txt", explain_to_string(q_rank, "formatted"))
    return {"top3_zones_per_borough": p_rank, "weekday_weekend_share": p_share}


# --------------------------------------------------------------------------- UDF vs built-in
def make_time_band_funcs(cfg: Dict[str, Any]):
    """Tiga implementasi label pita waktu: Python UDF, Pandas UDF, dan built-in ``when``."""
    cl = cfg["cleaning"]
    night, morning, evening = set(cl["night_hours"]), set(cl["morning_peak_hours"]), set(cl["evening_peak_hours"])

    def band_py(h):
        if h is None:
            return None
        if h in night:
            return "malam"
        if h in morning:
            return "puncak_pagi"
        if h in evening:
            return "puncak_sore"
        return "siang_lainnya"

    py_udf = F.udf(band_py, "string")

    @F.pandas_udf("string")
    def pandas_udf_band(h: pd.Series) -> pd.Series:
        conds = [h.isin(night), h.isin(morning), h.isin(evening)]
        return pd.Series(np.select(conds, ["malam", "puncak_pagi", "puncak_sore"], default="siang_lainnya"),
                         index=h.index)

    def builtin(col):
        return (F.when(col.isin(list(night)), "malam").when(col.isin(list(morning)), "puncak_pagi")
                 .when(col.isin(list(evening)), "puncak_sore").otherwise("siang_lainnya"))

    return py_udf, pandas_udf_band, builtin


def udf_benchmark(spark: SparkSession, trips: DataFrame, cfg: Dict[str, Any]) -> Dict[str, Any]:
    """Membandingkan waktu Python UDF vs Pandas UDF vs built-in pada sampel acak (hasil harus identik)."""
    total = trips.count()
    target = int(cfg["batch"]["udf_benchmark_rows"])
    frac = min(1.0, target / max(total, 1))
    base = trips.select("pickup_hour").sample(False, frac, seed=int(cfg["project"]["random_seed"])).cache()
    n = base.count()  # materialisasi sampel agar ketiga varian membaca data yang sama
    py_udf, pd_udf, builtin = make_time_band_funcs(cfg)
    base.limit(50).withColumn("b", pd_udf("pickup_hour")).collect()  # pemanasan worker Arrow
    variants = {"python_udf": lambda: base.withColumn("band", py_udf("pickup_hour")),
                "pandas_udf": lambda: base.withColumn("band", pd_udf("pickup_hour")),
                "builtin_when": lambda: base.withColumn("band", builtin(F.col("pickup_hour")))}
    times, results = {}, {}
    for name, make in variants.items():
        res, sec = time_it(lambda m=make: {r["band"]: r["count"] for r in m().groupBy("band").count().collect()})
        times[name], results[name] = sec, res
    base.unpersist()
    identical = results["python_udf"] == results["pandas_udf"] == results["builtin_when"]
    fastest = min(times, key=times.get)
    out = {"rows_benchmarked": n, "sample_fraction": round(frac, 6), "seconds": times,
           "results_identical": identical, "fastest": fastest,
           "speedup_vs_python_udf": {k: round(times["python_udf"] / v, 2) if v else None for k, v in times.items()},
           "note": "Pengukuran sekali jalan pada sampel; ulangi beberapa kali untuk laporan."}
    save_table(pd.DataFrame([{"variant": k, "seconds": v} for k, v in times.items()]), cfg, "udf_benchmark")
    return out


# --------------------------------------------------------------------------- orkestrasi
def run_batch(spark: SparkSession, cfg: Dict[str, Any]) -> Dict[str, Any]:
    """Menjalankan semua analisis batch, menyimpan tabel/gambar/gold, dan menulis ``batch_report.json``."""
    b = cfg["batch"]
    trips = load_silver(spark, cfg)
    zones = load_zones(spark, cfg)
    n_trips, count_sec = time_it(lambda: trips.count())
    log.info("Silver: %s baris", f"{n_trips:,}")
    timings: Dict[str, float] = {"count_silver": count_sec}
    tables: Dict[str, Any] = {}

    def run(name: str, df: DataFrame, table: str = None):
        pdf, sec = time_it(lambda: to_small_pandas(df))
        timings[name] = sec
        save_table(pdf, cfg, table or name)
        tables[name] = pdf
        log.info("%-28s %6.1fs  (%d baris)", name, sec, len(pdf))
        return pdf

    zc = zone_counts(trips, zones).cache()
    z_all = run("zone_counts_all", zc.orderBy(F.desc("trips")))
    top = run("q1_top_pickup_zones", q1_top_zones(zc, int(b["top_n_zones"])))
    run("q1b_top3_zones_per_borough", q1b_rank_in_borough(zc))
    q2 = run("q2_hour_by_dow_pivot", q2_hour_by_dow(trips))
    q3 = run("q3_provider_comparison", q3_provider(trips))
    q3h = run("q3b_provider_hourly", q3b_provider_hourly(trips))
    q4 = run("q4_distribution_by_borough", q4_distribution_by_borough(trips, zones))
    stats_df, bucket_df = q5_distance_fare(trips, b["distance_buckets"])
    q5s = run("q5_distance_fare_stats", stats_df)
    q5b = run("q5b_fare_by_distance_bucket", bucket_df)
    q6 = run("q6_weekday_weekend_hourly", q6_weekday_weekend(trips))
    q7 = run("q7_zone_demand_spikes", q7_zone_spikes(trips, zones, float(b["spike_zscore"]), int(b["spike_min_trips"])))
    q8 = run("q8_daily_trend_ma7", q8_daily_trend(trips))
    sql_res = sql_queries(spark, trips, zones, cfg)

    # bukti execution plan
    save_text(cfg, "explain_q1_zone_counts.txt", explain_to_string(q1_top_zones(zc, int(b["top_n_zones"])), "formatted"))
    save_text(cfg, "explain_q7_zone_spikes.txt",
              explain_to_string(q7_zone_spikes(trips, zones, float(b["spike_zscore"]), int(b["spike_min_trips"])), "formatted"))

    # gold (agregat kecil -> 1 file Parquet)
    gold = processed_path(cfg, "gold")
    (trips.groupBy("pu_loc", "pickup_hour", "pickup_dow").count().coalesce(1)
          .write.mode("overwrite").parquet(str(gold / "zone_hour_dow")))
    zc.coalesce(1).write.mode("overwrite").parquet(str(gold / "zone_counts"))

    # UDF
    udf_res = udf_benchmark(spark, trips, cfg)
    log.info("UDF benchmark: %s", udf_res["seconds"])

    # gambar
    figs = []
    figs.append(viz.barh(top, "Zone", "trips", f"Top {len(top)} zona pickup berdasarkan jumlah perjalanan", "q1_top_zones", cfg))
    p = q2.set_index("pickup_hour")
    p.columns = [DOW_LABELS[int(c)] for c in p.columns]
    figs.append(viz.heatmap(p, "Permintaan: jam x hari", "q2_hour_dow_heatmap", cfg, "hari", "jam"))
    ph = q3h.pivot(index="pickup_hour", columns="provider", values="count").reset_index().fillna(0)
    figs.append(viz.lines(ph, "pickup_hour", [c for c in ph.columns if c != "pickup_hour"],
                          "Perjalanan per jam menurut provider", "q3_provider_hourly", cfg, "perjalanan"))
    q6p = q6.pivot(index="pickup_hour", columns="is_weekend", values="avg_trips_per_day").reset_index()
    q6p.columns = ["pickup_hour"] + ["weekend" if c else "weekday" for c in q6p.columns[1:]]
    figs.append(viz.lines(q6p, "pickup_hour", [c for c in q6p.columns if c != "pickup_hour"],
                          "Rata-rata perjalanan per hari per jam: weekday vs weekend", "q6_weekday_weekend", cfg, "perjalanan/hari"))
    figs.append(viz.lines(q8, "pickup_date", ["trips", "trips_ma7"], "Perjalanan harian dan rata-rata bergerak 7 hari",
                          "q8_daily_trend", cfg, "perjalanan"))
    figs.append(viz.grouped_bar(q4, "Borough", ["dur_p50", "dur_p95"], "Durasi perjalanan (menit): median dan P95 per borough",
                                "q4_duration_by_borough", cfg, "menit"))
    q5b = q5b.copy()
    sp = [float(s) for s in b["distance_buckets"]]
    q5b["bucket_label"] = [f"{sp[int(i)]:g}-{sp[int(i) + 1]:g}" if int(i) < len(sp) - 1 else "invalid" for i in q5b["dist_bucket"]]
    figs.append(viz.grouped_bar(q5b, "bucket_label", ["avg_fare"], "Rata-rata tarif per bucket jarak (mil)",
                                "q5_fare_by_distance", cfg, "tarif (USD)"))

    report = {"rows_silver": n_trips, "timings_sec": timings,
              "tables_saved": list(tables) + ["sql_top3_zones_per_borough", "sql_weekday_weekend_share", "udf_benchmark"],
              "figures": [str(f.name) for f in figs], "udf_benchmark": udf_res,
              "q5_stats": q5s.to_dict(orient="records")[0],
              "n_zone_with_trips": int(len(z_all)), "spike_events_listed": int(len(q7)),
              "spike_definition": f"z-score >= {b['spike_zscore']} dan >= {b['spike_min_trips']} perjalanan pada slot (zona,tanggal,jam)"}
    update_metrics(cfg, "batch_report", report)
    return report
