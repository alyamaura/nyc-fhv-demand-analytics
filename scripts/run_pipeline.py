"""Pipeline otomatis: Ingestion -> Cleaning -> Batch Analytics -> Feature Engineering -> ML Training -> Clustering
(+ opsional: Streaming, Optimization).

Setiap tahap dijalankan sebagai proses terpisah (``python scripts/run_<tahap>.py``) sehingga:
* sesi Spark tiap tahap bersih (memori dilepas antar tahap),
* kegagalan satu tahap MENGHENTIKAN pipeline (dependency terjaga),
* perilaku sama dengan yang dijalankan Airflow.

Contoh:
  python scripts/run_pipeline.py                         # data penuh
  python scripts/run_pipeline.py --profile dev           # 1 file + sampel 5% (uji cepat dengan data asli)
  python scripts/run_pipeline.py --profile sample        # data SINTETIS (uji mekanik)
  python scripts/run_pipeline.py --from-stage batch --with-streaming --with-optimization
  python scripts/run_pipeline.py --dry-run
"""
import argparse
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from src.utils import (cfg_path, ensure_dirs, get_logger, list_raw_parquet, load_config,  # noqa: E402
                       output_dir, write_json)

CORE = [("ingestion", "run_ingestion.py"), ("cleaning", "run_cleaning.py"), ("batch", "run_batch.py"),
        ("features", "run_features.py"), ("ml", "run_ml.py"), ("clustering", "run_clustering.py")]
OPTIONAL = {"streaming": "run_streaming.py", "optimization": "run_optimization.py"}


def precheck(cfg, log, first_stage: str) -> None:
    """Memeriksa dataset sebelum menjalankan (hanya bila tahap ingestion ikut dijalankan)."""
    if first_stage != "ingestion":
        return
    files = list_raw_parquet(cfg)
    if not files:
        raise SystemExit(f"[GAGAL] Tidak ada file Parquet di {cfg_path(cfg, 'raw_dir')} "
                         f"(pola {cfg['paths']['raw_glob']}). Lihat README: 'Penempatan dataset'.")
    lookup = cfg_path(cfg, "lookup_csv")
    if not lookup.exists():
        raise SystemExit(f"[GAGAL] Taxi Zone Lookup tidak ada: {lookup}. Jalankan: python scripts/download_lookup.py")
    log.info("Precheck OK: %d file Parquet, lookup tersedia.", len(files))


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--profile", choices=["default", "dev", "sample"], default=None)
    ap.add_argument("--config", default=None)
    ap.add_argument("--max-files", type=int, default=None)
    ap.add_argument("--sample-fraction", type=float, default=None)
    names = [n for n, _ in CORE]
    ap.add_argument("--from-stage", choices=names, default="ingestion")
    ap.add_argument("--to-stage", choices=names, default="clustering")
    ap.add_argument("--with-streaming", action="store_true", help="jalankan streaming setelah batch")
    ap.add_argument("--with-optimization", action="store_true", help="jalankan demo optimasi setelah batch")
    ap.add_argument("--dry-run", action="store_true", help="hanya tampilkan rencana")
    args = ap.parse_args()

    cfg = load_config(args.config, args.profile)
    ensure_dirs(cfg)
    log = get_logger("pipeline", cfg)
    i0, i1 = names.index(args.from_stage), names.index(args.to_stage)
    plan = list(CORE[i0:i1 + 1])
    if args.with_streaming:
        plan.insert(next((i for i, (n, _) in enumerate(plan) if n == "features"), len(plan)), ("streaming", OPTIONAL["streaming"]))
    if args.with_optimization:
        plan.insert(next((i for i, (n, _) in enumerate(plan) if n == "features"), len(plan)), ("optimization", OPTIONAL["optimization"]))

    passthrough = []
    for flag, val in (("--profile", args.profile), ("--config", args.config), ("--max-files", args.max_files),
                      ("--sample-fraction", args.sample_fraction)):
        if val is not None:
            passthrough += [flag, str(val)]

    log.info("Profil: %s | Rencana: %s", cfg["profile"], " -> ".join(n for n, _ in plan))
    if cfg["profile"] == "sample":
        log.warning("PROFIL SAMPLE = DATA SINTETIS: hasil tidak bermakna, hanya uji mekanik.")
    if args.dry_run:
        return 0
    precheck(cfg, log, plan[0][0])

    results, t_all = [], time.perf_counter()
    for name, script in plan:
        log.info("=== TAHAP: %s ===", name)
        t0 = time.perf_counter()
        proc = subprocess.run([sys.executable, str(ROOT / "scripts" / script)] + passthrough, cwd=str(ROOT))
        sec = round(time.perf_counter() - t0, 1)
        results.append({"stage": name, "script": script, "returncode": proc.returncode, "seconds": sec})
        if proc.returncode != 0:
            log.error("Tahap '%s' GAGAL (kode %s). Pipeline dihentikan. Lihat docs/troubleshooting.md.", name, proc.returncode)
            break
        log.info("Tahap '%s' selesai dalam %.1f detik.", name, sec)

    ok = all(r["returncode"] == 0 for r in results) and len(results) == len(plan)
    summary = {"profile": cfg["profile"], "success": ok, "stages": results,
               "total_seconds": round(time.perf_counter() - t_all, 1),
               "outputs": {"tables": str(output_dir(cfg, "tables")), "figures": str(output_dir(cfg, "figures")),
                           "metrics": str(output_dir(cfg, "metrics")), "models": str(cfg_path(cfg, "models"))}}
    write_json(summary, output_dir(cfg, "metrics") / "pipeline_summary.json")
    print("\n" + "=" * 60 + "\nRINGKASAN PIPELINE (profil: %s)" % cfg["profile"])
    for r in results:
        print(f"  {r['stage']:<13} {'OK ' if r['returncode'] == 0 else 'GAGAL'}  {r['seconds']:>8.1f} s")
    print(f"  Total: {summary['total_seconds']} s | Sukses: {ok}")
    for k, v in summary["outputs"].items():
        print(f"  {k:<8}: {v}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
