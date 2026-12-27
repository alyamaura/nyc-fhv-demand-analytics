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

LaGuardia Airport (2.400.748 perjalanan) dan JFK Airport (1.966.770) menempati dua peringkat tertinggi dari 262 zona dengan perjalanan. Alokasi pengemudi di kawasan bandara dapat diprioritaskan, dengan tetap mempertimbangkan ketersediaan pengemudi dan waktu tunggu.

## 6.2 Q2 - Pola jam x hari
{{figure:q2_hour_dow_heatmap}}

Kombinasi hari dan jam dengan jumlah perjalanan kumulatif tertinggi adalah Sabtu pukul 19.00 (1.293.053 perjalanan). Pola ini mendukung penyesuaian kapasitas layanan menurut hari dan jam. Waktu mengikuti konfigurasi pipeline (UTC), bukan jam lokal NYC.

## 6.3 Q3 - Perbandingan provider
{{table:q3_provider_comparison}}

{{figure:q3_provider_hourly}}

Uber mencatat 91.205.468 perjalanan (72,07%), sedangkan Lyft 35.342.467 (27,93%). Rata-rata tarif masing-masing adalah USD 28,04 dan USD 25,92. Perbedaan ini bersifat deskriptif dan tidak membuktikan perbedaan harga untuk perjalanan yang setara.

## 6.4 Q4 - Distribusi durasi dan jarak per borough
{{table:q4_distribution_by_borough}}

Di antara lima borough utama, Manhattan memiliki durasi rata-rata tertinggi (21,19 menit), sedangkan Queens memiliki jarak rata-rata tertinggi (5,93 mil) dan persentil ke-95 durasi sebesar 53,10 menit. Estimasi waktu dan kapasitas layanan perlu mempertimbangkan variasi antarwilayah.

## 6.5 Q5 - Hubungan jarak dan tarif
{{table:q5_distance_fare_stats}}

{{table:q5b_fare_by_distance_bucket}}

Korelasi jarak-tarif sebesar 0,8565 dan durasi-tarif sebesar 0,8161 menunjukkan hubungan positif kuat. Kemiringan regresi sederhana sebesar USD 3,87 per mil menggambarkan asosiasi, bukan tarif marginal resmi atau hubungan sebab-akibat.

## 6.6 Q6 - Weekday vs weekend
{{figure:q6_weekday_weekend}}

Hari kerja mencatat 87.390.611 perjalanan selama 129 hari, sedangkan akhir pekan 39.157.324 selama 52 hari. Rata-rata harian akhir pekan (753.025) sekitar 11,2% lebih tinggi daripada hari kerja (677.447). Jam puncak masing-masing adalah 18.00 dan 08.00 (UTC).

## 6.7 Q7 - Lonjakan permintaan (Window Function)
{{table:q7_zone_demand_spikes}}

Lonjakan didefinisikan sebagai z-score minimal 2 dan minimal 30 perjalanan per slot zona-tanggal-jam. Crotona Park pada 27 Mei pukul 11.00 mencatat 67 perjalanan dibandingkan rata-rata 4,11, dengan z-score 19,04. Penyebab lonjakan tidak dapat dipastikan tanpa data eksternal.

Tren harian dan rata-rata bergerak 7 hari:

{{figure:q8_daily_trend}}

Puncak harian terjadi pada 7 Februari 2026 dengan 951.499 perjalanan. Rata-rata bergerak tujuh hari membantu memperhalus fluktuasi harian untuk perencanaan kapasitas.

## 6.8 Spark SQL
{{table:sql_top3_zones_per_borough}}

Spark SQL menghasilkan peringkat zona per borough yang konsisten dengan Q1, misalnya LaGuardia Airport di Queens (2.400.748) dan Crown Heights North di Brooklyn (1.653.969). Execution plan Q1 menunjukkan BroadcastHashJoin dan HashAggregate; Q7 menunjukkan Exchange, Sort, dan Window; SQL menunjukkan WindowGroupLimit dan Window. Bukti tersedia pada `outputs/metrics/explain_*.txt`.

## 6.9 UDF vs built-in
Waktu (detik): Python UDF {{metric:batch_report.udf_benchmark.seconds.python_udf}}; Pandas UDF {{metric:batch_report.udf_benchmark.seconds.pandas_udf}}; built-in `when` {{metric:batch_report.udf_benchmark.seconds.builtin_when}}. Hasil identik: {{metric:batch_report.udf_benchmark.results_identical}}.

Angka otomatis di atas berasal dari satu eksekusi tersimpan (1.999.709 baris). Tiga pengukuran terdokumentasi secara terpisah adalah sebagai berikut (detik):

| Percobaan | Python UDF | Pandas UDF | Built-in when |
|---|---:|---:|---:|
| 1 | 22,658 | 22,658 | 0,336 |
| 2 | 21,951 | 22,550 | 0,380 |
| 3 | 22,018 | 24,350 | 0,330 |
| Rata-rata | 22,209 | 23,186 | 0,349 |

Berdasarkan rata-rata sebelum pembulatan, built-in sekitar 63,70 kali lebih cepat daripada Python UDF dan 66,50 kali daripada Pandas UDF. Fungsi bawaan menghindari overhead pemrosesan Python; Pandas UDF tidak memberikan percepatan pada pengujian ini. Perbandingan tiga percobaan mengasumsikan konfigurasi dan beban kerja yang sama; tangkapan layar tidak menampilkan konfigurasi tersebut.

# 7. Streaming Analytics
Konfigurasi: window {{metric:streaming_report.config.window}}, watermark {{metric:streaming_report.config.watermark}}, output mode {{metric:streaming_report.config.output_mode}}, sink {{metric:streaming_report.config.sink}}.
Micro-batch berisi data: {{metric:streaming_report.n_micro_batches}} (>= 3: {{metric:streaming_report.meets_3_batches}}).

{{table:streaming_batches}}

{{table:streaming_demand_spikes}}

{{figure:streaming_provider_windows}}

Simulasi menggunakan data historis Rabu, 18 Maret 2026, untuk merepresentasikan hari kerja biasa, bukan hari libur awal tahun. Enam file berisi total 722.314 perjalanan dimasukkan bertahap (satu file per trigger). Window 10 menit memberikan granularitas pemantauan permintaan, sedangkan watermark 15 menit membatasi state dan toleransi keterlambatan berdasarkan event time. Mode `update` mengeluarkan agregat yang berubah; `foreachBatch` menyimpan hasil ke Parquet dan menampilkan ringkasan konsol. Checkpoint mendukung pemulihan progres.

Enam micro-batch berisi data (0, 2, 4, 6, 8, 10) memenuhi target minimal tiga; batch kosong memajukan watermark. LaGuardia Airport berada di posisi teratas pada lima batch, sedangkan East New York memimpin batch 2 (1.404 perjalanan pada window yang diperbarui). Windsor Terrace pada pukul 08.00 mencatat 31 perjalanan dibanding rata-rata 7,93 (z-score 5,20). Lincoln Square East pada pukul 22.40 meningkat dari 31 menjadi 66 perjalanan (112,9%). Temuan ini mendukung pemantauan alokasi pengemudi secara dinamis, tetapi hanya menggambarkan simulasi satu hari, bukan streaming langsung dari layanan produksi.

![Bukti micro-batch 0, 2, 4, 6, dan 8 pada profil default](bukti/streaming_microbatch.png){ width=75% }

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
