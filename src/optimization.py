"""Tahap 6 - Demonstrasi optimasi Spark: broadcast join, cache/persist, partition pruning, repartition/coalesce.

Setiap teknik dibandingkan SEBELUM vs SESUDAH (waktu eksekusi + bukti ``explain()``). Angka waktu bergantung
pada ukuran data dan mesin; pada data kecil efek optimasi bisa tidak terlihat atau terbalik. Laporkan apa adanya.
"""
from __future__ import annotations

import shutil
from pathlib import Path
from typing import Any, Dict

import pandas as pd
from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.batch_analytics import load_silver, load_zones
from src.utils import (explain_to_string, get_logger, processed_path, save_table, save_text, time_it,
                       to_small_pandas, update_metrics)

log = get_logger("optimization")


def _pick_month(silver: DataFrame, cfg: Dict[str, Any]):
    months = to_small_pandas(silver.groupBy("year", "month").count())
    want = cfg["ingestion"].get("benchmark_month")
    if want:
        y, m = (int(x) for x in want.split("-"))
        if not months[(months.year == y) & (months.month == m)].empty:
            return y, m
    first = months.sort_values(["year", "month"]).iloc[0]
    return int(first.year), int(first.month)


def _ratio(before: float, after: float) -> Any:
    return round(before / after, 2) if after else None


def broadcast_join_demo(spark: SparkSession, trips: DataFrame, zones: DataFrame, cfg) -> Dict[str, Any]:
    """Sort-merge join (broadcast & AQE dimatikan) vs broadcast hash join."""
    old_thr = spark.conf.get("spark.sql.autoBroadcastJoinThreshold")
    old_aqe = spark.conf.get("spark.sql.adaptive.enabled")
    cond = trips.pu_loc == zones.LocationID
    try:
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
        spark.conf.set("spark.sql.adaptive.enabled", "false")
        before_df = trips.join(zones, cond).groupBy("Borough").count()
        before_plan = explain_to_string(before_df, "formatted")
        _, t_before = time_it(lambda: before_df.collect())
    finally:
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", old_thr)
        spark.conf.set("spark.sql.adaptive.enabled", old_aqe)
    after_df = trips.join(F.broadcast(zones), cond).groupBy("Borough").count()
    after_plan = explain_to_string(after_df, "formatted")
    _, t_after = time_it(lambda: after_df.collect())
    save_text(cfg, "explain_opt_join_before.txt", before_plan)
    save_text(cfg, "explain_opt_join_after.txt", after_plan)
    return {"technique": "Broadcast join", "before_sec": t_before, "after_sec": t_after,
            "speedup": _ratio(t_before, t_after),
            "evidence_before": "SortMergeJoin" if "SortMergeJoin" in before_plan else "lihat explain_opt_join_before.txt",
            "evidence_after": "BroadcastHashJoin" if "BroadcastHashJoin" in after_plan else "lihat explain_opt_join_after.txt"}


def cache_demo(base: DataFrame) -> Dict[str, Any]:
    """Tiga agregasi pada data dasar yang sama: tanpa cache (hitung ulang) vs persist(MEMORY_AND_DISK)."""
    def workload(df: DataFrame):
        df.groupBy("pu_loc").count().collect()
        df.groupBy("pickup_hour").agg(F.avg("fare")).collect()
        df.groupBy("provider").agg(F.avg("trip_miles")).collect()

    _, t_before = time_it(lambda: workload(base))
    persisted = base.persist(StorageLevel.MEMORY_AND_DISK)
    _, t_mat = time_it(lambda: persisted.count())
    _, t_work = time_it(lambda: workload(persisted))
    persisted.unpersist()
    return {"technique": "Cache/persist (MEMORY_AND_DISK)", "before_sec": t_before,
            "after_sec": round(t_mat + t_work, 3), "speedup": _ratio(t_before, t_mat + t_work),
            "detail": {"materialize_sec": t_mat, "workload_after_cache_sec": t_work},
            "evidence_before": "3 aksi membaca ulang sumber", "evidence_after": "3 aksi membaca dari cache (setelah materialisasi)"}


def pruning_demo(silver: DataFrame, y: int, m: int, cfg) -> Dict[str, Any]:
    """Filter pada kolom partisi (year, month) vs filter pada kolom biasa (pickup_ts) untuk periode yang sama."""
    nxt = (y + (m // 12), (m % 12) + 1)
    lo, hi = f"{y}-{m:02d}-01", f"{nxt[0]}-{nxt[1]:02d}-01"
    agg = [F.count("*").alias("n"), F.avg("fare").alias("avg_fare")]
    non_part = silver.filter((F.col("pickup_ts") >= F.to_timestamp(F.lit(lo))) &
                             (F.col("pickup_ts") < F.to_timestamp(F.lit(hi)))).agg(*agg)
    part = silver.filter((F.col("year") == y) & (F.col("month") == m)).agg(*agg)
    p_before, p_after = explain_to_string(non_part, "formatted"), explain_to_string(part, "formatted")
    save_text(cfg, "explain_opt_pruning_before.txt", p_before)
    save_text(cfg, "explain_opt_pruning_after.txt", p_after)
    r1, t_before = time_it(lambda: non_part.first().asDict())
    r2, t_after = time_it(lambda: part.first().asDict())
    return {"technique": "Partition pruning", "before_sec": t_before, "after_sec": t_after,
            "speedup": _ratio(t_before, t_after), "same_row_count": r1["n"] == r2["n"],
            "evidence_before": "PartitionFilters kosong" if "PartitionFilters: []" in p_before else "lihat explain_opt_pruning_before.txt",
            "evidence_after": "PartitionFilters berisi year/month" if ("PartitionFilters: [isnotnull(year" in p_after or "year" in p_after.split("PartitionFilters")[-1][:120]) else "lihat explain_opt_pruning_after.txt"}


def repartition_demo(spark: SparkSession, trips: DataFrame, cfg) -> Dict[str, Any]:
    """Jumlah file keluaran: default (shuffle partitions) vs coalesce(1) untuk tabel gold kecil."""
    tmp = processed_path(cfg, "gold").parent / "_tmp_opt"
    if tmp.exists():
        shutil.rmtree(tmp)
    agg = trips.groupBy("pu_loc", "pickup_hour").count()
    res: Dict[str, Any] = {"technique": "Repartition/coalesce (jumlah file keluaran)"}
    for name, df in (("default", agg), ("coalesce_1", agg.coalesce(1))):
        _, sec = time_it(lambda d=df, n=name: d.write.mode("overwrite").parquet(str(tmp / n)))
        files = list((tmp / name).glob("*.parquet"))
        res[name] = {"seconds": sec, "n_files": len(files),
                     "total_kb": round(sum(f.stat().st_size for f in files) / 1024, 1)}
    shutil.rmtree(tmp, ignore_errors=True)
    res["before_sec"], res["after_sec"] = res["default"]["seconds"], res["coalesce_1"]["seconds"]
    res["speedup"] = _ratio(res["before_sec"], res["after_sec"])
    res["evidence_before"] = f"{res['default']['n_files']} file"
    res["evidence_after"] = f"{res['coalesce_1']['n_files']} file"
    return res


def run_optimization(spark: SparkSession, cfg: Dict[str, Any]) -> Dict[str, Any]:
    silver = load_silver(spark, cfg)
    zones = load_zones(spark, cfg)
    y, m = _pick_month(silver, cfg)
    log.info("Optimasi diuji pada bulan %d-%02d", y, m)
    month_df = silver.filter((F.col("year") == y) & (F.col("month") == m))
    base = month_df.select("pu_loc", "pickup_hour", "fare", "trip_miles", "provider")
    results = [broadcast_join_demo(spark, base, zones, cfg), cache_demo(base),
               pruning_demo(silver, y, m, cfg), repartition_demo(spark, base, cfg)]
    summary = pd.DataFrame([{k: r.get(k) for k in ("technique", "before_sec", "after_sec", "speedup",
                                                     "evidence_before", "evidence_after")} for r in results])
    save_table(summary, cfg, "optimization_summary")
    for r in results:
        log.info("%-45s sebelum=%.2fs sesudah=%.2fs x%s", r["technique"], r["before_sec"], r["after_sec"], r["speedup"])
    report = {"benchmark_month": f"{y}-{m:02d}", "results": results,
              "note": "Waktu sekali jalan; pada data kecil efek bisa tidak tampak. Ulangi 2-3 kali pada data penuh."}
    update_metrics(cfg, "optimization_report", report)
    return report
