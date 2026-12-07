"""Tahap 1 - Ingestion: inspeksi file, validasi, pembacaan, dan penulisan Parquet terpartisi (bronze).

Prinsip:
* Jumlah baris dan schema per file dibaca dari metadata Parquet (pyarrow) -> cepat, tanpa memuat data.
* Setiap file dibaca terpisah lalu di-cast ke tipe yang diharapkan sebelum ``unionByName``;
  ini mencegah error ``Parquet column cannot be converted`` bila tipe berubah antarbulan.
* Partisi hanya ``year`` dan ``month`` (maksimal 7 partisi) agar tidak terjadi small files.
  Baris di luar periode studi dialihkan ke ``year=0/month=0``.
"""
from __future__ import annotations

import re
import shutil
from pathlib import Path
from typing import Any, Dict, List

import pandas as pd
import pyarrow.parquet as pq
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, IntegerType, LongType, StringType, StructField,
                               StructType, TimestampType)

from src.spark_session import describe_spark
from src.utils import (cfg_path, dir_stats, get_logger, human_bytes, list_raw_parquet,
                       processed_path, resolve_columns, save_table, time_it, to_small_pandas,
                       update_metrics, explain_to_string, save_text, write_json, output_dir)

log = get_logger("ingestion")

# Tipe yang DIHARAPKAN untuk kolom FHVHV yang terdokumentasi di data dictionary TLC.
# Kolom lain pada file (mis. kolom baru) dipertahankan apa adanya dan dilaporkan.
EXPECTED_TYPES = {
    "hvfhs_license_num": StringType(), "dispatching_base_num": StringType(),
    "originating_base_num": StringType(),
    "request_datetime": TimestampType(), "on_scene_datetime": TimestampType(),
    "pickup_datetime": TimestampType(), "dropoff_datetime": TimestampType(),
    "PULocationID": IntegerType(), "DOLocationID": IntegerType(),
    "trip_miles": DoubleType(), "trip_time": LongType(),
    "base_passenger_fare": DoubleType(), "tolls": DoubleType(), "bcf": DoubleType(),
    "sales_tax": DoubleType(), "congestion_surcharge": DoubleType(), "airport_fee": DoubleType(),
    "cbd_congestion_fee": DoubleType(), "tips": DoubleType(), "driver_pay": DoubleType(),
    "shared_request_flag": StringType(), "shared_match_flag": StringType(),
    "access_a_ride_flag": StringType(), "wav_request_flag": StringType(),
    "wav_match_flag": StringType(),
}
EXPECTED_SCHEMA = StructType([StructField(n, t, True) for n, t in EXPECTED_TYPES.items()])
_CANON = {n.lower(): n for n in EXPECTED_TYPES}


# --------------------------------------------------------------------------- inspeksi (metadata)
def inspect_files(files: List[Path]) -> pd.DataFrame:
    """Inventaris file: ukuran, jumlah baris, row group, jumlah kolom (dari footer Parquet)."""
    rows = []
    for f in files:
        meta = pq.ParquetFile(f).metadata
        rows.append({"file": f.name, "size_mb": round(f.stat().st_size / 1024 ** 2, 2),
                     "num_rows": meta.num_rows, "row_groups": meta.num_row_groups,
                     "num_cols": meta.num_columns})
    return pd.DataFrame(rows)


def inspect_schemas(files: List[Path]) -> Dict[str, Dict[str, str]]:
    """Schema (nama kolom -> tipe Arrow) tiap file."""
    return {f.name: {fld.name: str(fld.type) for fld in pq.ParquetFile(f).schema_arrow}
            for f in files}


def detect_schema_drift(schemas: Dict[str, Dict[str, str]]) -> Dict[str, Any]:
    """Membandingkan schema semua file dengan file pertama."""
    names = list(schemas)
    ref = schemas[names[0]]
    details: Dict[str, Any] = {}
    for n in names[1:]:
        cur = schemas[n]
        missing = sorted(set(ref) - set(cur))
        extra = sorted(set(cur) - set(ref))
        changed = {c: [ref[c], cur[c]] for c in ref if c in cur and ref[c] != cur[c]}
        if missing or extra or changed:
            details[n] = {"missing": missing, "extra": extra, "type_changed": changed}
    return {"reference_file": names[0], "drift": bool(details), "details": details}


def validate_raw_inputs(cfg: Dict[str, Any], files: List[Path]) -> Dict[str, Any]:
    """Memeriksa keberadaan file, cakupan bulan, dan file lookup. Menghentikan proses bila tidak ada data."""
    raw_dir = cfg_path(cfg, "raw_dir")
    if not files:
        raise FileNotFoundError(
            f"Tidak ada file Parquet cocok dengan '{cfg['paths']['raw_glob']}' di {raw_dir}. "
            "Letakkan file fhvhv_tripdata_2026-01.parquet ... 2026-06.parquet di folder tersebut "
            "(lihat README, bagian 'Penempatan dataset').")
    months = sorted({m.group(0) for f in files if (m := re.search(r"\d{4}-\d{2}", f.name))})
    expected = cfg["period"]["expected_months"]
    missing_months = [m for m in expected if m not in months]
    lookup = cfg_path(cfg, "lookup_csv")
    warnings = []
    if cfg["ingestion"].get("max_files") is None and missing_months:
        warnings.append(f"Bulan tidak ditemukan pada nama file: {missing_months}")
    if not lookup.exists():
        warnings.append(f"Taxi Zone Lookup tidak ada di {lookup}. Jalankan: python scripts/download_lookup.py")
    for w in warnings:
        log.warning(w)
    return {"n_files": len(files), "months_in_filenames": months,
            "missing_months": missing_months, "lookup_exists": lookup.exists(), "warnings": warnings}


# --------------------------------------------------------------------------- pembacaan
def _cast_to_expected(df: DataFrame) -> DataFrame:
    for fld in df.schema.fields:
        canon = _CANON.get(fld.name.lower())
        if canon is None:
            continue
        target = EXPECTED_TYPES[canon]
        if fld.dataType != target:
            df = df.withColumn(fld.name, F.col(fld.name).cast(target))
    return df


def read_raw(spark: SparkSession, files: List[Path]) -> DataFrame:
    """Membaca semua file mentah: per file -> cast ke tipe harapan -> ``unionByName``."""
    parts = []
    for f in files:
        df = _cast_to_expected(spark.read.parquet(str(f)))
        parts.append(df.withColumn("source_file", F.lit(f.name)))
    out = parts[0]
    for p in parts[1:]:
        out = out.unionByName(p, allowMissingColumns=True)
    return out


def add_partition_columns(df: DataFrame, cfg: Dict[str, Any], pickup_col: str) -> DataFrame:
    """Menambah ``year`` dan ``month``. Pickup di luar periode studi/NULL -> year=0, month=0."""
    start = F.to_timestamp(F.lit(cfg["period"]["start"]))
    end = F.to_timestamp(F.lit(cfg["period"]["end_exclusive"]))
    in_period = (F.col(pickup_col) >= start) & (F.col(pickup_col) < end)
    return (df.withColumn("year", F.when(in_period, F.year(pickup_col)).otherwise(F.lit(0)).cast("int"))
              .withColumn("month", F.when(in_period, F.month(pickup_col)).otherwise(F.lit(0)).cast("int")))


def write_bronze(df: DataFrame, cfg: Dict[str, Any], pickup_col: str) -> Path:
    """Menulis Parquet terpartisi ``year/month``. ``repartition`` dengan kunci tanggal menyebar
    data merata sehingga tiap bulan menghasilkan beberapa file berukuran wajar (bukan ratusan file kecil)."""
    out = processed_path(cfg, "bronze")
    if out.exists():
        shutil.rmtree(out)
    out.parent.mkdir(parents=True, exist_ok=True)
    n = int(cfg["ingestion"]["write_partitions"])
    frac = cfg["ingestion"].get("sample_fraction")
    if frac:
        log.warning("MODE SAMPEL: hanya %.1f%% baris yang ditulis (bukan data penuh).", float(frac) * 100)
        df = df.sample(False, float(frac), seed=int(cfg["project"]["random_seed"]))
    df = add_partition_columns(df, cfg, pickup_col)
    df = df.withColumn("_pd", F.to_date(pickup_col)).repartition(n, "year", "month", "_pd").drop("_pd")
    df.write.mode("overwrite").partitionBy("year", "month").parquet(str(out))
    return out


# --------------------------------------------------------------------------- benchmark
def _full_scan_query(df: DataFrame, pu: str, dist: str):
    return lambda: df.groupBy(pu).agg(F.count("*").alias("n"), F.avg(dist).alias("avg_miles")).count()


def benchmark_read(spark: SparkSession, cfg: Dict[str, Any], files: List[Path],
                   bronze: Path, pickup_col: str, pu: str, dist: str,
                   drift: bool = False) -> Dict[str, Any]:
    """Membandingkan waktu baca: raw vs bronze (full scan) dan raw vs bronze (filter satu bulan).

    Bila schema berubah antarfile (``drift=True``) atau pembacaan langsung gagal saat eksekusi,
    sisi raw memakai ``read_raw()`` (cast per file) agar perbandingan tetap valid.
    """
    raw_mode = "spark.read.parquet(semua file)"
    if drift:
        raw_df = read_raw(spark, files)
        raw_mode = "read_raw() ber-cast per file (schema berubah antarfile)"
    else:
        raw_df = spark.read.parquet(*[str(f) for f in files])
        try:
            _full_scan_query(raw_df, pu, dist)()  # uji eksekusi; gagal bila ada konflik tipe
        except Exception as exc:  # noqa: BLE001
            log.warning("Pembacaan langsung raw gagal (%s); memakai read_raw() ber-cast.", str(exc)[:100])
            raw_df = read_raw(spark, files)
            raw_mode = "read_raw() ber-cast per file (fallback setelah error)"
    bronze_df = spark.read.parquet(str(bronze))

    months = to_small_pandas(bronze_df.filter("year > 0").groupBy("year", "month").count())
    if months.empty:
        return {"skipped": "tidak ada baris dalam periode studi"}
    want = cfg["ingestion"].get("benchmark_month")
    ym = [int(x) for x in want.split("-")] if want else None
    if not ym or months[(months.year == ym[0]) & (months.month == ym[1])].empty:
        first = months.sort_values(["year", "month"]).iloc[0]
        ym = [int(first.year), int(first.month)]
    y, m = ym
    nxt = (y + (m // 12), (m % 12) + 1)
    lo, hi = f"{y}-{m:02d}-01", f"{nxt[0]}-{nxt[1]:02d}-01"

    raw_month = raw_df.filter((F.col(pickup_col) >= F.to_timestamp(F.lit(lo))) &
                              (F.col(pickup_col) < F.to_timestamp(F.lit(hi))))
    br_month = bronze_df.filter((F.col("year") == y) & (F.col("month") == m))

    res: Dict[str, Any] = {"raw_read_mode": raw_mode, "benchmark_month": f"{y}-{m:02d}"}
    _, res["raw_full_scan_sec"] = time_it(_full_scan_query(raw_df, pu, dist))
    _, res["bronze_full_scan_sec"] = time_it(_full_scan_query(bronze_df, pu, dist))
    _, res["raw_month_filter_sec"] = time_it(_full_scan_query(raw_month, pu, dist))
    _, res["bronze_month_filter_sec"] = time_it(_full_scan_query(br_month, pu, dist))
    res["note"] = ("Pengukuran sekali jalan (cache OS ikut berpengaruh). Ulangi 2-3 kali dan laporkan "
                   "rata-rata bila dipakai di laporan.")
    plan = explain_to_string(br_month, "formatted")
    res["partition_pruning_plan_saved"] = str(save_text(cfg, "explain_bronze_month_filter.txt", plan))
    res["partition_pruning_detected"] = "PartitionFilters" in plan and "year" in plan
    return res


# --------------------------------------------------------------------------- orkestrasi tahap
def run_ingestion(spark: SparkSession, cfg: Dict[str, Any]) -> Dict[str, Any]:
    """Menjalankan seluruh tahap ingestion dan menulis ``outputs/metrics/ingestion_report.json``."""
    files = list_raw_parquet(cfg)
    validation = validate_raw_inputs(cfg, files)
    inv = inspect_files(files)
    save_table(inv, cfg, "ingestion_files_inventory")
    schemas = inspect_schemas(files)
    drift = detect_schema_drift(schemas)
    write_json(schemas, output_dir(cfg, "metrics") / "schema_raw_per_file.json")

    total_rows = int(inv.num_rows.sum())
    raw_bytes = int(sum(f.stat().st_size for f in files))
    log.info("%d file | %s baris (metadata) | %s", len(files), f"{total_rows:,}", human_bytes(raw_bytes))
    if drift["drift"]:
        log.warning("Terdeteksi perubahan schema antarfile: %s", list(drift["details"]))

    df = read_raw(spark, files)
    cols = resolve_columns(df.columns, cfg)
    extra_cols = sorted(set(df.columns) - {c for c in _CANON.values()} - {"source_file"})
    log.info("Peran kolom: %s", {k: v for k, v in cols.items()})
    if extra_cols:
        log.warning("Kolom di luar daftar harapan (dipertahankan apa adanya): %s", extra_cols)

    bronze, write_sec = time_it(lambda: write_bronze(df, cfg, cols["pickup_ts"]))
    bstats = dir_stats(bronze)
    log.info("Bronze ditulis: %s file, %.1f MB, %.1f detik", bstats["n_files"], bstats["total_mb"], write_sec)

    bronze_df = spark.read.parquet(str(bronze))
    rows_by_month = to_small_pandas(bronze_df.groupBy("year", "month").count().orderBy("year", "month"))
    save_table(rows_by_month, cfg, "ingestion_rows_by_month")
    bronze_rows = int(rows_by_month["count"].sum())
    sampled = bool(cfg["ingestion"].get("sample_fraction"))

    bench = benchmark_read(spark, cfg, files, bronze, cols["pickup_ts"], cols["pu_loc"], cols["distance"],
                           drift=drift["drift"])
    report = {
        "spark": describe_spark(spark),
        "validation": validation,
        "files": inv.to_dict(orient="records"),
        "total_rows_raw_metadata": total_rows,
        "raw_bytes": raw_bytes, "raw_size_human": human_bytes(raw_bytes),
        "meets_min_rows": total_rows >= int(cfg["ingestion"]["min_rows_requirement"]),
        "meets_min_gb": raw_bytes / 1024 ** 3 >= float(cfg["ingestion"]["min_gb_requirement"]),
        "schema_drift": drift,
        "column_roles": cols,
        "extra_columns_not_in_expected_schema": extra_cols,
        "bronze_path": str(bronze), "bronze_stats": bstats, "bronze_write_sec": write_sec,
        "bronze_rows": bronze_rows, "sampled": sampled,
        "rows_match_raw_metadata": (bronze_rows == total_rows) if not sampled else None,
        "rows_by_year_month": rows_by_month.to_dict(orient="records"),
        "size_compare": {"raw_mb": round(raw_bytes / 1024 ** 2, 2), "bronze_mb": bstats["total_mb"]},
        "benchmark": bench,
    }
    update_metrics(cfg, "ingestion_report", report)
    log.info("Ingestion selesai. Laporan: %s", output_dir(cfg, "metrics") / "ingestion_report.json")
    return report
