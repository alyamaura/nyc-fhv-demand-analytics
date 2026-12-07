"""Tahap 2 - Cleaning: bronze -> silver.

Alur: standardisasi nama kolom -> pemeriksaan aturan (satu pass agregasi) -> filter baris valid
-> kolom turunan -> deduplikasi -> tulis Parquet terpartisi + laporan kualitas data.
Semua ambang berasal dari ``config['cleaning']`` (dapat disesuaikan setelah inspeksi).
"""
from __future__ import annotations

import shutil
import pandas as pd
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from src.utils import (cfg_path, dir_stats, get_logger, processed_path, resolve_columns,
                       save_table, time_it, to_small_pandas, update_metrics)

log = get_logger("cleaning")

CANONICAL = ["provider_code", "pickup_ts", "dropoff_ts", "pu_loc", "do_loc", "trip_miles", "fare"]


# --------------------------------------------------------------------------- lookup
def load_lookup(spark: SparkSession, cfg: Dict[str, Any]) -> Optional[DataFrame]:
    """Membaca Taxi Zone Lookup (LocationID, Borough, Zone, service_zone). None bila file tidak ada."""
    path = cfg_path(cfg, "lookup_csv")
    if not path.exists():
        log.warning("Lookup tidak ditemukan: %s (validasi ID zona & join zona dilewati).", path)
        return None
    lk = spark.read.option("header", True).csv(str(path))
    lower = {c.lower(): c for c in lk.columns}
    need = ["locationid", "borough", "zone"]
    missing = [n for n in need if n not in lower]
    if missing:
        raise KeyError(f"Kolom lookup tidak lengkap, hilang: {missing}. Kolom ada: {lk.columns}")
    out = lk.select(F.col(lower["locationid"]).cast("int").alias("LocationID"),
                    F.col(lower["borough"]).alias("Borough"),
                    F.col(lower["zone"]).alias("Zone"),
                    (F.col(lower["service_zone"]) if "service_zone" in lower else F.lit(None)).alias("service_zone"))
    return out.filter(F.col("LocationID").isNotNull())


# --------------------------------------------------------------------------- standardisasi
def standardize(df: DataFrame, cfg: Dict[str, Any]) -> DataFrame:
    """Mengganti nama kolom aktual menjadi nama kanonik dan memilih kolom yang diperlukan."""
    c = resolve_columns(df.columns, cfg)
    sel = [
        F.col(c["provider"]).cast("string").alias("provider_code"),
        F.col(c["pickup_ts"]).cast("timestamp").alias("pickup_ts"),
        F.col(c["dropoff_ts"]).cast("timestamp").alias("dropoff_ts"),
        F.col(c["pu_loc"]).cast("int").alias("pu_loc"),
        F.col(c["do_loc"]).cast("int").alias("do_loc"),
        F.col(c["distance"]).cast("double").alias("trip_miles"),
        F.col(c["fare"]).cast("double").alias("fare"),
    ]
    if c.get("duration"):
        sel.append(F.col(c["duration"]).cast("long").alias("trip_time_sec"))
    for role in ("driver_pay", "tips", "tolls"):
        if c.get(role):
            sel.append(F.col(c[role]).cast("double").alias(role))
    for part in ("year", "month"):
        if part in df.columns:
            sel.append(F.col(part).cast("int").alias(part))
    return df.select(*sel)


# --------------------------------------------------------------------------- aturan validasi
def rule_expressions(cfg: Dict[str, Any], valid_ids: Optional[List[int]],
                     has_year: bool = True) -> Dict[str, Column]:
    """Ekspresi pelanggaran (True = baris melanggar). NULL dianggap tidak melanggar aturan rentang
    karena sudah ditangkap aturan null terpisah."""
    cl = cfg["cleaning"]
    dur = F.col("dropoff_ts").cast("long") - F.col("pickup_ts").cast("long")
    nz = lambda e: F.coalesce(e, F.lit(False))  # noqa: E731
    rules = {
        "null_pickup_or_dropoff": F.col("pickup_ts").isNull() | F.col("dropoff_ts").isNull(),
        "null_location": F.col("pu_loc").isNull() | F.col("do_loc").isNull(),
        "null_distance_or_fare": F.col("trip_miles").isNull() | F.col("fare").isNull(),
        "dropoff_not_after_pickup": nz(F.col("dropoff_ts") <= F.col("pickup_ts")),
        "duration_out_of_range": nz((dur < int(cl["min_duration_sec"])) | (dur > int(cl["max_duration_sec"]))),
        "distance_out_of_range": nz((F.col("trip_miles") < float(cl["min_miles"])) |
                                    (F.col("trip_miles") > float(cl["max_miles"]))),
        "fare_out_of_range": nz((F.col("fare") < float(cl["min_fare"])) |
                                (F.col("fare") > float(cl["max_fare"]))),
        "pickup_outside_study_period": (F.col("year") == 0) if has_year else F.lit(False),
    }
    if valid_ids:
        rules["invalid_location_id"] = nz(~F.col("pu_loc").isin(valid_ids) | ~F.col("do_loc").isin(valid_ids))
    return rules


def apply_rules(df: DataFrame, cfg: Dict[str, Any], valid_ids: Optional[List[int]]) -> Tuple[DataFrame, List[str]]:
    """Menambahkan kolom boolean ``viol_<aturan>`` dan ``is_valid``. Mengembalikan (df, nama aturan)."""
    rules = rule_expressions(cfg, valid_ids, has_year="year" in df.columns)
    for name, expr in rules.items():
        df = df.withColumn(f"viol_{name}", F.coalesce(expr, F.lit(False)))
    any_viol = F.lit(False)
    for name in rules:
        any_viol = any_viol | F.col(f"viol_{name}")
    return df.withColumn("is_valid", ~any_viol), list(rules)


def add_derived_columns(df: DataFrame, cfg: Dict[str, Any]) -> DataFrame:
    """Kolom turunan: durasi, nama provider, tanggal/jam/hari, indikator weekend, tarif per mil."""
    pm = cfg.get("provider_map", {})
    mapping = F.create_map(*[x for kv in pm.items() for x in (F.lit(kv[0]), F.lit(kv[1]))]) if pm else None
    provider = F.coalesce(mapping[F.col("provider_code")], F.col("provider_code")) if mapping is not None \
        else F.col("provider_code")
    dur = (F.col("dropoff_ts").cast("long") - F.col("pickup_ts").cast("long"))
    out = (df.withColumn("duration_sec", dur)
             .withColumn("duration_min", F.round(dur / 60.0, 3))
             .withColumn("provider", provider)
             .withColumn("pickup_date", F.to_date("pickup_ts"))
             .withColumn("pickup_hour", F.hour("pickup_ts"))
             .withColumn("pickup_dow", (((F.dayofweek("pickup_ts") + 5) % 7) + 1))  # 1=Senin ... 7=Minggu
             .withColumn("is_weekend", (((F.dayofweek("pickup_ts") + 5) % 7) + 1) >= 6)
             .withColumn("fare_per_mile", F.col("fare") / F.col("trip_miles")))
    for opt in ("tips", "tolls"):
        if opt in out.columns:
            out = out.withColumn(opt, F.coalesce(F.col(opt), F.lit(0.0)))
    return out


# --------------------------------------------------------------------------- orkestrasi
def clean_data(spark: SparkSession, cfg: Dict[str, Any]) -> Dict[str, Any]:
    """Bronze -> silver beserta laporan kualitas (``outputs/metrics/cleaning_report.json``)."""
    bronze = processed_path(cfg, "bronze")
    if not Path(bronze).exists():
        raise FileNotFoundError(f"Bronze belum ada: {bronze}. Jalankan tahap ingestion lebih dulu.")
    silver = processed_path(cfg, "silver")

    df = standardize(spark.read.parquet(str(bronze)), cfg)
    lookup = load_lookup(spark, cfg)
    valid_ids = [r[0] for r in lookup.select("LocationID").collect()] if lookup is not None else None  # <= ~270 baris

    flagged, rule_names = apply_rules(df, cfg, valid_ids)
    base_cols = [c for c in df.columns if c not in ("year", "month")]
    aggs = [F.count(F.lit(1)).alias("total_rows"),
            F.sum(F.col("is_valid").cast("long")).alias("valid_rows")]
    aggs += [F.sum(F.col(f"viol_{n}").cast("long")).alias(f"viol_{n}") for n in rule_names]
    aggs += [F.sum(F.col(c).isNull().cast("long")).alias(f"null_{c}") for c in base_cols]
    if "trip_time_sec" in df.columns:
        diff = F.abs(F.col("trip_time_sec") - (F.col("dropoff_ts").cast("long") - F.col("pickup_ts").cast("long")))
        aggs.append(F.sum(F.coalesce((diff > 60).cast("long"), F.lit(0))).alias("trip_time_mismatch_gt60s"))
    stats, agg_sec = time_it(lambda: flagged.agg(*aggs).first().asDict())
    total = int(stats["total_rows"])
    valid = int(stats["valid_rows"] or 0)
    log.info("Rows: %s | valid: %s (%.2f%%) | %.1fs", f"{total:,}", f"{valid:,}", 100 * valid / max(total, 1), agg_sec)

    good = add_derived_columns(flagged.filter(F.col("is_valid")), cfg)
    drop_cols = [c for c in good.columns if c.startswith("viol_")] + ["is_valid"]
    good = good.drop(*drop_cols)

    if cfg["cleaning"].get("deduplicate", True):
        keys = [k for k in cfg["cleaning"]["dedup_keys"] if k in good.columns]
        good = good.dropDuplicates(keys)
    else:
        keys = []

    if Path(silver).exists():
        shutil.rmtree(silver)
    Path(silver).parent.mkdir(parents=True, exist_ok=True)
    n = int(cfg["ingestion"]["write_partitions"])
    _, write_sec = time_it(lambda: good.repartition(n, "year", "month", "pickup_date")
                           .write.mode("overwrite").partitionBy("year", "month").parquet(str(silver)))
    after = spark.read.parquet(str(silver)).count()
    sstats = dir_stats(silver)

    rule_rows = [{"aturan": n_, "baris_melanggar": int(stats[f"viol_{n_}"] or 0),
                  "persen": round(100 * int(stats[f"viol_{n_}"] or 0) / max(total, 1), 4)} for n_ in rule_names]
    save_table(pd.DataFrame(rule_rows), cfg, "cleaning_rule_counts")
    null_rows = [{"kolom": c, "jumlah_null": int(stats[f"null_{c}"] or 0),
                  "persen": round(100 * int(stats[f"null_{c}"] or 0) / max(total, 1), 4)} for c in base_cols]
    save_table(pd.DataFrame(null_rows), cfg, "cleaning_null_profile")

    report = {
        "rows_before": total, "rows_after_rules": valid, "rows_after_dedup": int(after),
        "rows_removed_total": total - int(after),
        "rows_removed_by_rules": total - valid, "rows_removed_as_duplicates": valid - int(after) if keys else 0,
        "pct_retained": round(100 * after / max(total, 1), 4),
        "rule_violations_non_exclusive": rule_rows, "null_profile": null_rows,
        "trip_time_mismatch_gt60s": stats.get("trip_time_mismatch_gt60s"),
        "thresholds": cfg["cleaning"], "dedup_keys_used": keys,
        "location_validation": "lookup" if valid_ids else "dilewati (lookup tidak ada)",
        "silver_path": str(silver), "silver_stats": sstats,
        "timings_sec": {"quality_scan": agg_sec, "write_silver": write_sec},
        "note": "Satu baris dapat melanggar beberapa aturan; jumlah per aturan tidak saling eksklusif.",
    }
    update_metrics(cfg, "cleaning_report", report)
    log.info("Silver: %s baris (%s file).", f"{after:,}", sstats["n_files"])
    return report
