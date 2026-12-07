"""Memeriksa kelengkapan keluaran tiap tahap SEBELUM di-commit / dilaporkan.

Contoh: python scripts/check_outputs.py --stage batch
        python scripts/check_outputs.py --stage all
Tahap: ingestion cleaning batch optimization streaming ml clustering all
Opsi --no-models: lewati pemeriksaan folder models/ (berguna pada clone GitHub bersih; models/ tidak di-commit).
Kode keluar 0 = lengkap; 1 = ada file yang hilang.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.cli import parse_args  # noqa: E402
from src.utils import cfg_path, output_dir  # noqa: E402

T, F, M = "tables", "figures", "metrics"
EXPECTED = {
    "ingestion": [(M, "ingestion_report.json"), (M, "schema_raw_per_file.json"), (M, "explain_bronze_month_filter.txt"),
                  (T, "ingestion_files_inventory.csv"), (T, "ingestion_rows_by_month.csv")],
    "cleaning": [(M, "cleaning_report.json"), (T, "cleaning_rule_counts.csv"), (T, "cleaning_null_profile.csv")],
    "batch": [(M, "batch_report.json"), (M, "explain_q1_zone_counts.txt"), (M, "explain_q7_zone_spikes.txt"),
              (M, "explain_sql_zone_rank.txt")]
             + [(T, f"{n}.csv") for n in ("zone_counts_all", "q1_top_pickup_zones", "q1b_top3_zones_per_borough",
                                           "q2_hour_by_dow_pivot", "q3_provider_comparison", "q3b_provider_hourly",
                                           "q4_distribution_by_borough", "q5_distance_fare_stats",
                                           "q5b_fare_by_distance_bucket", "q6_weekday_weekend_hourly",
                                           "q7_zone_demand_spikes", "q8_daily_trend_ma7", "sql_top3_zones_per_borough",
                                           "sql_weekday_weekend_share", "udf_benchmark")]
             + [(F, f"{n}.png") for n in ("q1_top_zones", "q2_hour_dow_heatmap", "q3_provider_hourly",
                                           "q4_duration_by_borough", "q5_fare_by_distance", "q6_weekday_weekend",
                                           "q8_daily_trend")],
    "optimization": [(M, "optimization_report.json"), (M, "explain_opt_join_before.txt"), (M, "explain_opt_join_after.txt"),
                     (M, "explain_opt_pruning_before.txt"), (M, "explain_opt_pruning_after.txt"),
                     (T, "optimization_summary.csv")],
    "streaming": [(M, "streaming_report.json")] + [(T, f"{n}.csv") for n in (
        "streaming_batches", "streaming_progress", "streaming_demand_spikes", "streaming_rising_zones",
        "streaming_provider_window", "streaming_top_zones")] + [(F, "streaming_provider_windows.png")],
    "ml": [(M, "features_report.json"), (M, "ml_regression_report.json"), (T, "ml_regression_comparison.csv"),
           (T, "ml_regression_metrics.csv"), (F, "ml_pred_vs_actual.png")],
    "clustering": [(M, "kmeans_report.json"), (T, "kmeans_k_selection.csv"), (T, "kmeans_cluster_profile.csv"),
                   (T, "kmeans_zone_clusters.csv"), (F, "kmeans_elbow_silhouette.png"), (F, "kmeans_pca_clusters.png")],
}
MODELS = {"ml": ["best_regression_*"], "clustering": ["kmeans_zones"]}


def main() -> int:
    args, cfg = parse_args(__doc__, extra=[
        (("--stage",), {"choices": list(EXPECTED) + ["all"], "required": True}),
        (("--no-models",), {"action": "store_true", "help": "lewati pemeriksaan folder models/"})])
    stages = list(EXPECTED) if args.stage == "all" else [args.stage]
    root_missing = 0
    print(f"Folder keluaran: {cfg_path(cfg, 'outputs')} | profil: {cfg['profile']}")
    for st in stages:
        miss = [(k, n) for k, n in EXPECTED[st] if not (output_dir(cfg, k) / n).exists()]
        for pat in ([] if args.no_models else MODELS.get(st, [])):
            if not list(cfg_path(cfg, "models").glob(pat)):
                miss.append(("models", pat))
        status = "LENGKAP" if not miss else f"KURANG {len(miss)} item"
        print(f"\n[{st}] {status} ({len(EXPECTED[st])} file diperiksa)")
        for k, n in miss:
            print(f"   HILANG: {k}/{n}")
        root_missing += len(miss)
    print("\nHASIL:", "SEMUA LENGKAP" if root_missing == 0 else f"{root_missing} item hilang - jalankan tahap terkait lagi")
    return 0 if root_missing == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
