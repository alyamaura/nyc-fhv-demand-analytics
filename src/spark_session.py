"""Pembuatan SparkSession (local mode) dengan konfigurasi eksplisit dari config.yaml.

Catatan penting local mode:
* Driver dan executor berjalan dalam SATU JVM, sehingga ``spark.executor.memory`` tidak berlaku;
  seluruh memori diatur lewat ``spark.driver.memory``.
* ``spark.driver.memory`` hanya berlaku jika JVM belum berjalan. Pada Jupyter, restart kernel
  bila nilainya diubah.
"""
from __future__ import annotations

import os
import sys
from typing import Any, Dict, Optional

from pyspark.sql import SparkSession

from src.utils import abs_path


def build_spark(cfg: Dict[str, Any], app_name: str = "NYC-Mobility",
                extra_conf: Optional[Dict[str, str]] = None) -> SparkSession:
    """Membuat (atau mengambil) SparkSession sesuai ``cfg['spark']``."""
    s = cfg["spark"]
    # Pastikan worker Python = interpreter yang sama dengan virtual environment aktif.
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    builder = (
        SparkSession.builder.appName(app_name)
        .master(f"local[{int(s['master_cores'])}]")
        .config("spark.driver.memory", str(s["driver_memory"]))
        .config("spark.driver.maxResultSize", str(s.get("max_result_size", "1g")))
        .config("spark.sql.shuffle.partitions", str(int(s["shuffle_partitions"])))
        .config("spark.sql.adaptive.enabled", str(bool(s.get("adaptive_enabled", True))).lower())
        .config("spark.sql.session.timeZone", str(s.get("timezone", "UTC")))
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.ui.port", str(s.get("ui_port", 4040)))
        .config("spark.ui.showConsoleProgress", "false")
        # Apache Arrow (toPandas kecil & Pandas UDF) pada Java 17/21 butuh opsi netty berikut.
        .config("spark.driver.extraJavaOptions", "-Dio.netty.tryReflectionSetAccessible=true")
        .config("spark.executor.extraJavaOptions", "-Dio.netty.tryReflectionSetAccessible=true")
    )
    local_dir = cfg["paths"].get("spark_local_dir")
    if local_dir:
        d = abs_path(cfg, local_dir)
        d.mkdir(parents=True, exist_ok=True)
        builder = builder.config("spark.local.dir", str(d))
    for k, v in (extra_conf or {}).items():
        builder = builder.config(k, v)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def describe_spark(spark: SparkSession) -> Dict[str, Any]:
    """Ringkasan konfigurasi runtime (untuk laporan & notebook)."""
    conf = spark.sparkContext.getConf()
    return {
        "spark_version": spark.version,
        "master": spark.sparkContext.master,
        "default_parallelism": spark.sparkContext.defaultParallelism,
        "driver_memory": conf.get("spark.driver.memory", "default"),
        "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"),
        "adaptive_enabled": spark.conf.get("spark.sql.adaptive.enabled"),
        "ui_url": spark.sparkContext.uiWebUrl,
    }
