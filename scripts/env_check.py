"""Pemeriksaan environment: Python, Java, RAM, disk, PySpark, tulis-baca Parquet, dan dataset.
Jalankan di SETIAP perangkat anggota sebelum bekerja:  python scripts/env_check.py
"""
import os
import platform
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.utils import cfg_path, list_raw_parquet, load_config  # noqa: E402


def main() -> int:
    ok = True
    print("Python   :", sys.version.split()[0], "| OS:", platform.platform())
    if sys.version_info < (3, 10):
        print("  [!] Gunakan Python 3.10 atau lebih baru"); ok = False
    try:
        out = subprocess.run(["java", "-version"], capture_output=True, text=True)
        print("Java     :", (out.stderr or out.stdout).splitlines()[0])
    except FileNotFoundError:
        print("Java     : TIDAK DITEMUKAN (pasang JDK 17, set JAVA_HOME)"); ok = False
    print("JAVA_HOME:", os.environ.get("JAVA_HOME"))
    try:
        import psutil
        print("RAM (GB) :", round(psutil.virtual_memory().total / 1024 ** 3, 1))
    except ImportError:
        print("RAM      : (pip install psutil)")
    free = shutil.disk_usage(".").free / 1024 ** 3
    print(f"Disk bebas: {free:.1f} GB (disarankan >= 40 GB)")
    cfg = load_config()
    files = list_raw_parquet(cfg)
    print(f"Dataset  : {len(files)} file Parquet di {cfg_path(cfg, 'raw_dir')} | lookup ada: {cfg_path(cfg, 'lookup_csv').exists()}")
    try:
        from src.spark_session import build_spark
        c = load_config(profile="sample")
        c["spark"]["master_cores"] = 2
        spark = build_spark(c, "env-check")
        print("Spark    :", spark.version)
        tmp = tempfile.mkdtemp()
        spark.range(1000).write.mode("overwrite").parquet(os.path.join(tmp, "t"))
        good = spark.read.parquet(os.path.join(tmp, "t")).count() == 1000
        print("Tulis/baca Parquet:", good)
        import pandas as pd
        spark.range(3).toPandas()
        print("toPandas (Arrow)  : OK")
        spark.stop()
        ok = ok and good
    except Exception as exc:  # noqa: BLE001
        print("Spark    : GAGAL ->", str(exc)[:300]); ok = False
    print("\nHASIL:", "SIAP" if ok else "ADA MASALAH (lihat docs/troubleshooting.md)")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
