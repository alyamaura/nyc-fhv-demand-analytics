"""Argumen baris perintah bersama untuk semua script di ``scripts/``."""
from __future__ import annotations

import argparse
from typing import Any, Dict, List, Optional, Tuple

from src.utils import ensure_dirs, get_logger, load_config


def parse_args(description: str, extra: Optional[List[Tuple[tuple, dict]]] = None,
               argv: Optional[List[str]] = None) -> Tuple[argparse.Namespace, Dict[str, Any]]:
    """Membuat parser standar (--profile, --config, --max-files, --sample-fraction) dan memuat konfigurasi."""
    ap = argparse.ArgumentParser(description=description,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--profile", choices=["default", "dev", "sample"], default=None,
                    help="default=data penuh | dev=1 file + sampel 5%% | sample=data sintetis (uji mekanik)")
    ap.add_argument("--config", default=None, help="path config.yaml alternatif")
    ap.add_argument("--max-files", type=int, default=None, help="batasi jumlah file mentah (mode dev)")
    ap.add_argument("--sample-fraction", type=float, default=None, help="sampel baris saat ingestion, mis. 0.05")
    for a, kw in (extra or []):
        ap.add_argument(*a, **kw)
    args = ap.parse_args(argv)
    overrides: Dict[str, Any] = {}
    if args.max_files is not None:
        overrides.setdefault("ingestion", {})["max_files"] = args.max_files
    if args.sample_fraction is not None:
        overrides.setdefault("ingestion", {})["sample_fraction"] = args.sample_fraction
    cfg = load_config(args.config, args.profile, overrides or None)
    ensure_dirs(cfg)
    log = get_logger("cli", cfg)
    log.info("Profil aktif: %s", cfg["profile"])
    if cfg["profile"] == "sample":
        log.warning("PROFIL SAMPLE = DATA SINTETIS. Hasil hanya untuk menguji mekanik pipeline.")
    return args, cfg
