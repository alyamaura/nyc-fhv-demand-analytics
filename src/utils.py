"""Utilitas umum: konfigurasi, path, logging, pengukuran waktu, resolusi kolom, I/O kecil.

Seluruh modul lain mengambil konfigurasi lewat ``load_config`` sehingga tidak ada path
yang di-hardcode. Path relatif selalu diselesaikan terhadap root project.
"""
from __future__ import annotations

import contextlib
import copy
import io
import json
import logging
import os
import sys
import time
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional

import yaml

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_CONFIG = PROJECT_ROOT / "config" / "config.yaml"


# --------------------------------------------------------------------------- konfigurasi
def project_root() -> Path:
    """Root project (folder yang berisi README.md)."""
    return PROJECT_ROOT


def _deep_merge(base: Dict[str, Any], override: Dict[str, Any]) -> Dict[str, Any]:
    out = copy.deepcopy(base)
    for key, val in (override or {}).items():
        if isinstance(val, dict) and isinstance(out.get(key), dict):
            out[key] = _deep_merge(out[key], val)
        else:
            out[key] = copy.deepcopy(val)
    return out


def _load_dotenv(path: Path) -> None:
    """Pembaca .env sederhana (tanpa dependency). Tidak menimpa variabel yang sudah ada."""
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip())


def load_config(path: Optional[str] = None, profile: Optional[str] = None,
                overrides: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """Memuat config.yaml, menerapkan profil, variabel lingkungan, dan override manual.

    Urutan prioritas (tertinggi di akhir): config.yaml < profil < .env/env var < overrides.
    """
    _load_dotenv(PROJECT_ROOT / ".env")
    cfg_path = Path(path) if path else DEFAULT_CONFIG
    if not cfg_path.exists():
        raise FileNotFoundError(f"File konfigurasi tidak ditemukan: {cfg_path}")
    with open(cfg_path, "r", encoding="utf-8") as fh:
        cfg = yaml.safe_load(fh)

    profile = profile or os.environ.get("NYC_PROFILE") or "default"
    profiles = cfg.pop("profiles", {}) or {}
    if profile != "default":
        if profile not in profiles:
            raise ValueError(f"Profil '{profile}' tidak dikenal. Pilihan: default, {', '.join(profiles)}")
        cfg = _deep_merge(cfg, profiles[profile])
    cfg["profile"] = profile

    env_map = {
        "NYC_RAW_DIR": ("paths", "raw_dir", str),
        "NYC_LOOKUP_CSV": ("paths", "lookup_csv", str),
        "SPARK_DRIVER_MEMORY": ("spark", "driver_memory", str),
        "SPARK_CORES": ("spark", "master_cores", int),
        "SPARK_SHUFFLE_PARTITIONS": ("spark", "shuffle_partitions", int),
        "SPARK_LOCAL_DIR": ("paths", "spark_local_dir", str),
    }
    for env, (sec, key, cast) in env_map.items():
        val = os.environ.get(env, "").strip()
        # profil 'sample' selalu memakai data sintetisnya sendiri
        if val and not (profile == "sample" and env in ("NYC_RAW_DIR", "NYC_LOOKUP_CSV")):
            cfg[sec][key] = cast(val)

    if overrides:
        cfg = _deep_merge(cfg, overrides)
    cfg["_root"] = str(PROJECT_ROOT)
    return cfg


def abs_path(cfg: Dict[str, Any], rel: Any) -> Path:
    """Mengubah path relatif (terhadap root project) menjadi path absolut."""
    p = Path(str(rel)).expanduser()
    return p if p.is_absolute() else Path(cfg["_root"]) / p


def cfg_path(cfg: Dict[str, Any], key: str) -> Path:
    """Path absolut dari ``cfg['paths'][key]``."""
    return abs_path(cfg, cfg["paths"][key])


def processed_path(cfg: Dict[str, Any], key: str) -> Path:
    """Path absolut subfolder di bawah ``processed_dir`` (bronze, silver, gold, ml_features)."""
    return cfg_path(cfg, "processed_dir") / cfg["paths"][key]


def output_dir(cfg: Dict[str, Any], kind: str) -> Path:
    """Folder keluaran: tables | figures | metrics (dibuat bila belum ada)."""
    d = cfg_path(cfg, "outputs") / kind
    d.mkdir(parents=True, exist_ok=True)
    return d


def ensure_dirs(cfg: Dict[str, Any]) -> None:
    """Membuat folder kerja yang diperlukan."""
    for key in ("processed_dir", "models", "outputs", "logs"):
        cfg_path(cfg, key).mkdir(parents=True, exist_ok=True)
    for kind in ("tables", "figures", "metrics"):
        output_dir(cfg, kind)


# --------------------------------------------------------------------------- logging
def get_logger(name: str, cfg: Optional[Dict[str, Any]] = None) -> logging.Logger:
    """Logger konsol (+ file ``logs/pipeline.log`` bila cfg diberikan)."""
    logger = logging.getLogger(name)
    if logger.handlers:
        return logger
    logger.setLevel(logging.INFO)
    fmt = logging.Formatter("%(asctime)s | %(levelname)-7s | %(name)s | %(message)s", "%H:%M:%S")
    sh = logging.StreamHandler(sys.stdout)
    sh.setFormatter(fmt)
    logger.addHandler(sh)
    if cfg is not None:
        try:
            log_dir = cfg_path(cfg, "logs")
            log_dir.mkdir(parents=True, exist_ok=True)
            fh = logging.FileHandler(log_dir / "pipeline.log", encoding="utf-8")
            fh.setFormatter(fmt)
            logger.addHandler(fh)
        except OSError:
            pass
    logger.propagate = False
    return logger


# --------------------------------------------------------------------------- waktu & ukuran
@contextlib.contextmanager
def timer():
    """Context manager: ``with timer() as t: ...; t.seconds``."""
    class _T:
        seconds = 0.0
    t = _T()
    start = time.perf_counter()
    try:
        yield t
    finally:
        t.seconds = time.perf_counter() - start


def time_it(fn: Callable[[], Any]) -> tuple:
    """Menjalankan ``fn`` dan mengembalikan (hasil, detik)."""
    start = time.perf_counter()
    result = fn()
    return result, round(time.perf_counter() - start, 3)


def human_bytes(n: float) -> str:
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if abs(n) < 1024.0:
            return f"{n:,.1f} {unit}"
        n /= 1024.0
    return f"{n:,.1f} PB"


def dir_stats(path: Path, suffix: str = ".parquet") -> Dict[str, Any]:
    """Jumlah file, total byte, dan ukuran rata-rata file di bawah ``path``."""
    files = [f for f in Path(path).rglob(f"*{suffix}") if f.is_file()] if Path(path).exists() else []
    total = sum(f.stat().st_size for f in files)
    return {
        "n_files": len(files),
        "total_bytes": total,
        "total_mb": round(total / 1024 ** 2, 2),
        "avg_file_mb": round(total / len(files) / 1024 ** 2, 2) if files else 0.0,
    }


# --------------------------------------------------------------------------- kolom
def resolve_columns(actual: Iterable[str], cfg: Dict[str, Any]) -> Dict[str, Optional[str]]:
    """Memetakan peran logis (pickup_ts, fare, ...) ke nama kolom AKTUAL.

    Pencocokan tidak sensitif huruf. Peran wajib (``columns.required``) yang tidak ditemukan
    memunculkan ``KeyError`` berisi daftar kolom yang tersedia, sehingga tidak ada asumsi diam-diam.
    """
    cols = list(actual)
    lower = {c.lower(): c for c in cols}
    spec = cfg["columns"]
    required = set(spec.get("required", []))
    mapping: Dict[str, Optional[str]] = {}
    for role, cands in spec.items():
        if role == "required":
            continue
        found = next((lower[c.lower()] for c in cands if c.lower() in lower), None)
        mapping[role] = found
        if found is None and role in required:
            raise KeyError(f"Kolom untuk peran '{role}' tidak ditemukan. Kandidat: {cands}. "
                           f"Kolom tersedia: {cols}. Perbarui 'columns' di config/config.yaml.")
    return mapping


# --------------------------------------------------------------------------- I/O hasil
def write_json(obj: Any, path: Path) -> Path:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(obj, fh, indent=2, ensure_ascii=False, default=str)
    return path


def read_json(path: Path, default: Any = None) -> Any:
    path = Path(path)
    if not path.exists():
        return default
    with open(path, "r", encoding="utf-8") as fh:
        return json.load(fh)


def update_metrics(cfg: Dict[str, Any], name: str, payload: Dict[str, Any]) -> Path:
    """Menulis ``outputs/metrics/<name>.json`` dengan penanda profil dan waktu."""
    payload = dict(payload)
    payload["_profile"] = cfg.get("profile", "default")
    payload["_generated_at"] = time.strftime("%Y-%m-%d %H:%M:%S")
    if cfg.get("profile") == "sample":
        payload["_warning"] = "DATA SINTETIS - hanya uji mekanik pipeline, hasil tidak bermakna."
    return write_json(payload, output_dir(cfg, "metrics") / f"{name}.json")


def to_small_pandas(df, max_rows: int = 50_000):
    """Mengubah Spark DataFrame HASIL AGREGASI KECIL menjadi pandas.

    Pengaman: gagal bila hasil melebihi ``max_rows`` agar ``toPandas`` tidak dipakai pada data besar.
    """
    pdf = df.limit(max_rows + 1).toPandas()
    if len(pdf) > max_rows:
        raise ValueError(f"Hasil > {max_rows} baris; agregasi dulu sebelum konversi ke pandas.")
    return pdf


def save_table(pdf, cfg: Dict[str, Any], name: str):
    """Menyimpan tabel kecil (pandas) ke ``outputs/tables/<name>.csv``."""
    path = output_dir(cfg, "tables") / f"{name}.csv"
    pdf.to_csv(path, index=False)
    return path


def explain_to_string(df, mode: str = "formatted") -> str:
    """Menangkap keluaran ``df.explain(mode)`` sebagai string (untuk disimpan sebagai bukti)."""
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        df.explain(mode=mode)
    return buf.getvalue()


def save_text(cfg: Dict[str, Any], name: str, text: str) -> Path:
    path = output_dir(cfg, "metrics") / name
    path.write_text(text, encoding="utf-8")
    return path


def list_raw_parquet(cfg: Dict[str, Any]) -> List[Path]:
    """Daftar file Parquet mentah sesuai ``paths.raw_dir`` dan ``paths.raw_glob`` (terurut)."""
    raw_dir = cfg_path(cfg, "raw_dir")
    files = sorted(raw_dir.glob(cfg["paths"]["raw_glob"])) if raw_dir.exists() else []
    max_files = cfg.get("ingestion", {}).get("max_files")
    return files[: int(max_files)] if max_files else files
