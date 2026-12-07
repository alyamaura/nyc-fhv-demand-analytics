---
title: "NYC Mobility Intelligence: Big Data Analytics for Ride Demand, Fare Prediction, and Demand Clustering"
subtitle: "Proyek Akhir Pemrograman untuk Big Data (SD-3339C)"
author: "Alya Maura Raditha; M. Ragil Rizki Mulya; Dwi Sri Yanti Manullang"
date: "[ISI: tanggal pengumpulan]"
---

> **STATUS: TEMPLAT.** Penanda `{{...}}` diisi otomatis dari hasil eksekusi pipeline oleh `python scripts/generate_report.py`
> (menghasilkan `report/laporan_generated.md`). Bagian bertanda **[TULIS: ...]** wajib ditulis kelompok berdasarkan
> output nyata. Jangan memasukkan angka yang tidak berasal dari hasil eksekusi. Batas: maksimal 15 halaman di luar lampiran.

# 1. Pendahuluan
**[TULIS: latar belakang (1 paragraf), tujuan, dan 5-7 pertanyaan bisnis yang dijawab. Rujuk dokumen tugas.]**

Pertanyaan bisnis yang dijawab oleh pipeline: (Q1) zona pickup dengan permintaan tertinggi; (Q2) pola permintaan jam x hari;
(Q3) perbandingan provider; (Q4) distribusi durasi dan jarak per borough; (Q5) hubungan jarak-tarif; (Q6) weekday vs weekend;
(Q7) lonjakan permintaan zona-jam.

# 2. Deskripsi Dataset
Sumber: NYC TLC Trip Record Data (High Volume FHV), Januari-Juni 2026, format Parquet.

* Jumlah file: {{metric:ingestion_report.validation.n_files}}
* Total baris (metadata Parquet): {{metric:ingestion_report.total_rows_raw_metadata}}
* Ukuran data mentah: {{metric:ingestion_report.raw_size_human}}
* Memenuhi >= 5 juta baris: {{metric:ingestion_report.meets_min_rows}}; memenuhi >= 1 GB: {{metric:ingestion_report.meets_min_gb}}
* Perubahan schema antarbulan: {{metric:ingestion_report.schema_drift.drift}}

{{table:ingestion_files_inventory}}

Baris per bulan (bronze):

{{table:ingestion_rows_by_month}}

**[TULIS: kolom utama (waktu, lokasi, jarak, tarif) dan catatan temuan schema. Lihat `docs/data_dictionary.md`.]**

# 3. Arsitektur Pipeline
Lihat `docs/architecture.md`. Lapisan: raw -> bronze (Parquet terpartisi year/month) -> silver (bersih) -> gold/tabel/model.
Orkestrasi: Airflow DAG `ingest >> cleaning >> batch_analytics >> model_training`.

**[TULIS/TEMPEL: diagram arsitektur dan penjelasan singkat setiap lapisan.]**

# 4. Setup Spark dan Ingestion
Mode: local mode, `driver.memory` = {{metric:ingestion_report.spark.driver_memory}}, `spark.sql.shuffle.partitions` = {{metric:ingestion_report.spark.shuffle_partitions}}, Spark {{metric:ingestion_report.spark.spark_version}}.
Pada local mode, executor berada dalam proses driver sehingga `spark.executor.memory` tidak berlaku.

* Berkas bronze: {{metric:ingestion_report.bronze_stats.n_files}} file, rata-rata {{metric:ingestion_report.bronze_stats.avg_file_mb}} MB per file
* Ukuran: mentah {{metric:ingestion_report.size_compare.raw_mb}} MB vs bronze {{metric:ingestion_report.size_compare.bronze_mb}} MB
* Benchmark baca (detik): raw full scan {{metric:ingestion_report.benchmark.raw_full_scan_sec}}; bronze full scan {{metric:ingestion_report.benchmark.bronze_full_scan_sec}}; raw filter bulan {{metric:ingestion_report.benchmark.raw_month_filter_sec}}; bronze filter bulan {{metric:ingestion_report.benchmark.bronze_month_filter_sec}}
* Partition pruning terdeteksi di execution plan: {{metric:ingestion_report.benchmark.partition_pruning_detected}}

**[TULIS: interpretasi benchmark + tangkapan layar Spark UI (DAG/stages) tahap ingestion.]**

# 5. Data Cleaning dan Kualitas Data
* Baris sebelum cleaning: {{metric:cleaning_report.rows_before}}
* Baris setelah aturan: {{metric:cleaning_report.rows_after_rules}}
* Baris setelah deduplikasi: {{metric:cleaning_report.rows_after_dedup}} ({{metric:cleaning_report.pct_retained}} % dipertahankan)

{{table:cleaning_rule_counts}}

**[TULIS: justifikasi tiap ambang (`config.yaml > cleaning`) berdasarkan distribusi data dan dampaknya.]**

# 6. Batch Analytics
Teknik: DataFrame API, Spark SQL, join (broadcast), pivot, Window Function, UDF vs Pandas UDF vs built-in.

## 6.1 Q1 - Zona pickup teratas
{{table:q1_top_pickup_zones}}

{{figure:q1_top_zones}}

**[TULIS: interpretasi Q1.]**

## 6.2 Q2 - Pola jam x hari
{{figure:q2_hour_dow_heatmap}}

**[TULIS: interpretasi Q2.]**

## 6.3 Q3 - Perbandingan provider
{{table:q3_provider_comparison}}

{{figure:q3_provider_hourly}}

**[TULIS: interpretasi Q3.]**

## 6.4 Q4 - Distribusi durasi dan jarak per borough
{{table:q4_distribution_by_borough}}

## 6.5 Q5 - Hubungan jarak dan tarif
{{table:q5_distance_fare_stats}}

{{table:q5b_fare_by_distance_bucket}}

## 6.6 Q6 - Weekday vs weekend
{{figure:q6_weekday_weekend}}

## 6.7 Q7 - Lonjakan permintaan (Window Function)
{{table:q7_zone_demand_spikes}}

Tren harian dan rata-rata bergerak 7 hari:

{{figure:q8_daily_trend}}

## 6.8 Spark SQL
{{table:sql_top3_zones_per_borough}}

## 6.9 UDF vs built-in
Waktu (detik): Python UDF {{metric:batch_report.udf_benchmark.seconds.python_udf}}; Pandas UDF {{metric:batch_report.udf_benchmark.seconds.pandas_udf}}; built-in `when` {{metric:batch_report.udf_benchmark.seconds.builtin_when}}. Hasil identik: {{metric:batch_report.udf_benchmark.results_identical}}.

**[TULIS: interpretasi Q4-Q7, SQL, dan UDF; rujuk `outputs/metrics/explain_*.txt` untuk execution plan.]**

# 7. Streaming Analytics
Konfigurasi: window {{metric:streaming_report.config.window}}, watermark {{metric:streaming_report.config.watermark}}, output mode {{metric:streaming_report.config.output_mode}}, sink {{metric:streaming_report.config.sink}}.
Micro-batch berisi data: {{metric:streaming_report.n_micro_batches}} (>= 3: {{metric:streaming_report.meets_3_batches}}).

{{table:streaming_batches}}

{{table:streaming_demand_spikes}}

{{figure:streaming_provider_windows}}

**[TULIS: alasan pemilihan window/watermark/output mode, interpretasi spike dan zona dengan permintaan meningkat; sertakan tangkapan layar output 3 micro-batch.]**

# 8. Machine Learning (MLlib)
## 8.1 Regresi
Target: {{metric:ml_regression_report.target}}; data latih {{metric:ml_regression_report.n_train}}, uji {{metric:ml_regression_report.n_test}}; tuning: {{metric:ml_regression_report.tuning}}.
Baseline (prediksi rata-rata) RMSE: {{metric:ml_regression_report.baseline_rmse_predict_mean}}.

{{table:ml_regression_comparison}}

Model terbaik: {{metric:ml_regression_report.best_model}}.

{{figure:ml_pred_vs_actual}}

**[TULIS: alasan pemilihan target, pencegahan target leakage, interpretasi RMSE/MAE/R2 dibanding baseline, keterbatasan (pelatihan pada sampel).]**

## 8.2 K-Means
Jumlah zona: {{metric:kmeans_report.n_zones}}; k terpilih: {{metric:kmeans_report.chosen_k}} (dipilih oleh: {{metric:kmeans_report.chosen_by}}); silhouette: {{metric:kmeans_report.silhouette_final}}.

{{table:kmeans_k_selection}}

{{figure:kmeans_elbow_silhouette}}

{{table:kmeans_cluster_profile}}

{{figure:kmeans_pca_clusters}}

**[TULIS: makna bisnis tiap cluster. Label pada kolom `label_heuristik` hanya titik awal otomatis; tinjau dan ganti dengan interpretasi Anda.]**

# 9. Optimasi Spark
{{table:optimization_summary}}

**[TULIS: interpretasi waktu sebelum/sesudah dan bukti `explain()` (`outputs/metrics/explain_opt_*.txt`). Jujur bila optimasi tidak memberi percepatan pada ukuran data tertentu.]**

# 10. Insight dan Rekomendasi Bisnis
**[TULIS 3-5 insight. Setiap insight WAJIB menyertakan bukti (tabel/grafik/angka dari bagian di atas). Format: Temuan - Bukti - Rekomendasi - Keterbatasan.]**

# 11. Pembagian Tugas
| Anggota | Peran | Deliverable | Bukti commit |
|---|---|---|---|
| Alya Maura Raditha | **[ISI]** | **[ISI]** | **[ISI: tautan commit/PR]** |
| M. Ragil Rizki Mulya | **[ISI]** | **[ISI]** | **[ISI]** |
| Dwi Sri Yanti Manullang | **[ISI]** | **[ISI]** | **[ISI]** |

# 12. Kesimpulan
**[TULIS: ringkasan temuan utama, keterbatasan (RAM 16 GB, pelatihan pada sampel, local mode, Airflow standalone), dan saran pengembangan.]**

# Lampiran
* A. Penggunaan AI: `docs/ai_usage.md`
* B. Execution plan: `outputs/metrics/explain_*.txt`
* C. Repositori GitHub: **[ISI tautan]**
