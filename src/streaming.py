"""Tahap 4 - Structured Streaming dari data PERJALANAN ASLI (file source).

Alur:
1. ``prepare_stream_files``: ambil ``num_days`` hari dari silver, urutkan menurut waktu pickup, potong menjadi
   ``num_files`` file Parquet kecil (staging).
2. ``run_streaming``: jalankan ``readStream`` pada folder input; file dimasukkan SATU PER SATU (rename atomik),
   dan setiap file menghasilkan satu micro-batch (``maxFilesPerTrigger=1``).
3. Event time = ``pickup_ts``; window tumbling + ``withWatermark``; stream-static join dengan Taxi Zone Lookup;
   outputMode ``update``; sink ``foreachBatch`` (cetak ringkasan + tulis Parquet); ``checkpointLocation`` aktif.
4. Analisis hasil stream: deteksi zona dengan permintaan meningkat/lonjakan dan perbandingan provider.
"""
from __future__ import annotations

import os
import shutil
import time
from pathlib import Path
from typing import Any, Dict, List

import pandas as pd
import pyarrow.parquet as pq
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, IntegerType, StringType, StructField, StructType,
                               TimestampType)

from src import visualization as viz
from src.batch_analytics import load_silver, load_zones
from src.utils import (cfg_path, get_logger, save_table, to_small_pandas, update_metrics, write_json,
                       output_dir)

log = get_logger("streaming")

STREAM_SCHEMA = StructType([
    StructField("pickup_ts", TimestampType(), True), StructField("pu_loc", IntegerType(), True),
    StructField("do_loc", IntegerType(), True), StructField("provider", StringType(), True),
    StructField("trip_miles", DoubleType(), True), StructField("fare", DoubleType(), True)])


def _reset_dir(path: Path) -> Path:
    if path.exists():
        shutil.rmtree(path)
    path.mkdir(parents=True, exist_ok=True)
    return path


def prepare_stream_files(spark: SparkSession, cfg: Dict[str, Any]) -> Dict[str, Any]:
    """Memotong data asli (silver) menjadi file kecil berurutan waktu di folder staging."""
    s = cfg["streaming"]
    silver = load_silver(spark, cfg)
    start = s.get("start_date") or silver.agg(F.min("pickup_date")).first()[0]
    start = pd.to_datetime(str(start)).date()
    end = start + pd.Timedelta(days=int(s["num_days"]) - 1)
    window_df = (silver.filter((F.col("pickup_date") >= F.lit(str(start)).cast("date")) &
                               (F.col("pickup_date") <= F.lit(str(end)).cast("date")))
                 .select([f.name for f in STREAM_SCHEMA.fields]))
    t0, t1 = window_df.agg(F.min(F.col("pickup_ts").cast("long")), F.max(F.col("pickup_ts").cast("long"))).first()
    if t0 is None:
        raise ValueError(f"Tidak ada data silver pada {start}..{end}. Atur streaming.start_date di config.yaml.")
    n_files = int(s["num_files"])
    step = max(1.0, (t1 - t0 + 1) / n_files)
    sliced = window_df.withColumn("_slice", F.least(F.lit(n_files - 1), F.floor((F.col("pickup_ts").cast("long") - F.lit(t0)) / F.lit(step))).cast("int"))
    staging = _reset_dir(cfg_path(cfg, "streaming_staging"))
    files: List[Path] = []
    for i in range(n_files):
        out = staging / f"slice_{i:02d}"
        sliced.filter(F.col("_slice") == i).drop("_slice").coalesce(1).write.mode("overwrite").parquet(str(out))
        parts = sorted(out.glob("part-*.parquet"))
        if parts:
            final = staging / f"slice_{i:02d}.parquet"
            shutil.move(str(parts[0]), str(final))
            files.append(final)
        shutil.rmtree(out, ignore_errors=True)
    rows = [pq.ParquetFile(f).metadata.num_rows for f in files]
    log.info("Staging: %d file, %s baris, tanggal %s..%s", len(files), f"{sum(rows):,}", start, end)
    return {"files": files, "rows_per_file": rows, "start_date": str(start), "end_date": str(end)}


def build_stream(spark: SparkSession, cfg: Dict[str, Any], input_dir: Path) -> DataFrame:
    """Membangun DataFrame streaming teragregasi (window + watermark + stream-static join)."""
    s = cfg["streaming"]
    zones = load_zones(spark, cfg)
    src = (spark.readStream.schema(STREAM_SCHEMA)
           .option("maxFilesPerTrigger", int(s["max_files_per_trigger"]))
           .parquet(str(input_dir)))
    joined = src.join(F.broadcast(zones), src.pu_loc == zones.LocationID, "left")          # stream-static join
    return (joined.withWatermark("pickup_ts", s["watermark"])
            .groupBy(F.window("pickup_ts", s["window_duration"]), "pu_loc", "Zone", "Borough", "provider")
            .agg(F.count("*").alias("trips"),
                 F.round(F.avg("fare"), 2).alias("avg_fare"),
                 F.round(F.avg("trip_miles"), 2).alias("avg_miles")))


def analyze_stream_output(spark: SparkSession, cfg: Dict[str, Any], out_dir: Path) -> Dict[str, Any]:
    """Analisis hasil stream: ambil versi TERBARU tiap (window, zona, provider), lalu deteksi pola."""
    s = cfg["streaming"]
    raw = spark.read.parquet(str(out_dir / "windows"))
    w_latest = Window.partitionBy("window_start", "pu_loc", "provider").orderBy(F.desc("batch_id"))
    latest = (raw.withColumn("_rn", F.row_number().over(w_latest)).filter("_rn = 1").drop("_rn"))
    zone_win = (latest.groupBy("window_start", "pu_loc", "Zone", "Borough")
                .agg(F.sum("trips").alias("trips")))

    wz = Window.partitionBy("pu_loc")
    spikes = (zone_win.withColumn("zone_mean", F.avg("trips").over(wz)).withColumn("zone_std", F.stddev_pop("trips").over(wz))
              .withColumn("zscore", F.when(F.col("zone_std") > 0, (F.col("trips") - F.col("zone_mean")) / F.col("zone_std")))
              .filter((F.col("zscore") >= float(s["spike_zscore"])) & (F.col("trips") >= int(s["spike_min_trips"])))
              .select("window_start", "pu_loc", "Zone", "Borough", "trips", F.round("zone_mean", 2).alias("zone_mean"),
                      F.round("zscore", 2).alias("zscore")).orderBy(F.desc("zscore")).limit(30))

    wt = Window.partitionBy("pu_loc").orderBy("window_start")
    rising = (zone_win.withColumn("prev_trips", F.lag("trips").over(wt))
              .filter(F.col("prev_trips") >= int(s["spike_min_trips"]))
              .withColumn("growth_pct", F.round(100 * (F.col("trips") - F.col("prev_trips")) / F.col("prev_trips"), 1))
              .filter(F.col("growth_pct") > 0)
              .select("window_start", "pu_loc", "Zone", "Borough", "prev_trips", "trips", "growth_pct")
              .orderBy(F.desc("growth_pct")).limit(30))

    prov = (latest.groupBy("window_start", "provider").agg(F.sum("trips").alias("trips")).orderBy("window_start", "provider"))
    top_zone = (zone_win.groupBy("pu_loc", "Zone").agg(F.sum("trips").alias("trips")).orderBy(F.desc("trips")).limit(10))

    out = {"spikes": to_small_pandas(spikes), "rising": to_small_pandas(rising),
           "provider_window": to_small_pandas(prov), "top_zones": to_small_pandas(top_zone)}
    save_table(out["spikes"], cfg, "streaming_demand_spikes")
    save_table(out["rising"], cfg, "streaming_rising_zones")
    save_table(out["provider_window"], cfg, "streaming_provider_window")
    save_table(out["top_zones"], cfg, "streaming_top_zones")
    pw = out["provider_window"].pivot(index="window_start", columns="provider", values="trips").fillna(0).reset_index()
    if len(pw) > 0:
        viz.lines(pw, "window_start", [c for c in pw.columns if c != "window_start"],
                  "Stream: perjalanan per window 10 menit menurut provider", "streaming_provider_windows", cfg, "perjalanan")
    return out


def run_streaming(spark: SparkSession, cfg: Dict[str, Any]) -> Dict[str, Any]:
    """Menjalankan simulasi streaming lengkap dan menulis ``streaming_report.json``."""
    s = cfg["streaming"]
    prep = prepare_stream_files(spark, cfg)
    input_dir = _reset_dir(cfg_path(cfg, "streaming_input"))
    out_dir = _reset_dir(cfg_path(cfg, "streaming_output"))
    ckpt = cfg_path(cfg, "checkpoint")
    if s.get("reset_checkpoint", True) and ckpt.exists():
        shutil.rmtree(ckpt)
    ckpt.mkdir(parents=True, exist_ok=True)

    batch_log: List[Dict[str, Any]] = []

    def process_batch(batch_df: DataFrame, batch_id: int) -> None:
        batch_df = batch_df.persist()
        flat = batch_df.select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                               "pu_loc", "Zone", "Borough", "provider", "trips", "avg_fare", "avg_miles",
                               F.lit(int(batch_id)).alias("batch_id"))
        n_rows = flat.count()
        if n_rows == 0:
            # Spark menjalankan batch kosong tambahan untuk memajukan watermark (tanpa data baru): tidak dihitung.
            log.info("Batch %d kosong (hanya memajukan watermark) - dilewati.", batch_id)
            batch_df.unpersist()
            return
        flat.write.mode("append").parquet(str(out_dir / "windows"))
        top = (flat.groupBy("pu_loc", "Zone").agg(F.sum("trips").alias("trips_in_updated_windows"))
               .orderBy(F.desc("trips_in_updated_windows")).limit(5))
        top_pdf = to_small_pandas(top)
        print(f"\n=== Micro-batch {batch_id} | baris window yang diperbarui: {n_rows} ===")
        print(top_pdf.to_string(index=False))
        batch_log.append({"batch_id": int(batch_id), "updated_window_rows": int(n_rows),
                          "top_zone": str(top_pdf.iloc[0]["Zone"]),
                          "top_zone_trips": int(top_pdf.iloc[0]["trips_in_updated_windows"])})
        batch_df.unpersist()

    stream_df = build_stream(spark, cfg, input_dir)
    query = (stream_df.writeStream.outputMode("update").foreachBatch(process_batch)
             .option("checkpointLocation", str(ckpt)).queryName("nyc_demand_monitor").start())
    try:
        for i, f in enumerate(prep["files"]):
            tmp = input_dir / f".tmp_{f.name}"
            shutil.copy(f, tmp)
            os.replace(tmp, input_dir / f.name)  # rename atomik: Spark hanya melihat file utuh
            log.info("File %d/%d dimasukkan: %s (%s baris)", i + 1, len(prep["files"]), f.name, f"{prep['rows_per_file'][i]:,}")
            query.processAllAvailable()
            time.sleep(float(s.get("trigger_pause_sec", 1)))
        progress = list(query.recentProgress)
    finally:
        query.stop()

    prog_rows = [{"batchId": p["batchId"], "numInputRows": p["numInputRows"],
                  "processedRowsPerSecond": p.get("processedRowsPerSecond"),
                  "watermark": p.get("eventTime", {}).get("watermark"),
                  "stateRowsTotal": (p.get("stateOperators") or [{}])[0].get("numRowsTotal"),
                  "stateRowsUpdated": (p.get("stateOperators") or [{}])[0].get("numRowsUpdated"),
                  "rowsDroppedByWatermark": (p.get("stateOperators") or [{}])[0].get("numRowsDroppedByWatermark"),
                  "triggerExecutionMs": p.get("durationMs", {}).get("triggerExecution")} for p in progress]
    save_table(pd.DataFrame(prog_rows), cfg, "streaming_progress")
    save_table(pd.DataFrame(batch_log), cfg, "streaming_batches")
    analysis = analyze_stream_output(spark, cfg, out_dir)
    report = {"start_date": prep["start_date"], "end_date": prep["end_date"], "files": len(prep["files"]),
              "rows_per_file": prep["rows_per_file"], "micro_batches": batch_log, "progress": prog_rows,
              "config": {"window": s["window_duration"], "watermark": s["watermark"], "output_mode": "update",
                         "sink": "foreachBatch -> Parquet (append) + ringkasan konsol",
                         "checkpoint": str(ckpt), "max_files_per_trigger": s["max_files_per_trigger"]},
              "n_spikes": int(len(analysis["spikes"])), "n_rising": int(len(analysis["rising"])),
              "n_micro_batches": len(batch_log), "meets_3_batches": len(batch_log) >= 3}
    update_metrics(cfg, "streaming_report", report)
    log.info("Streaming selesai: %d micro-batch.", len(batch_log))
    return report
