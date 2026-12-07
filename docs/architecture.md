# Arsitektur Pipeline - NYC Mobility Intelligence

## Diagram alur (medallion sederhana)

```
data/raw/fhvhv_tripdata_2026-0[1-6].parquet      data/raw/taxi_zone_lookup.csv
              |                                              |
              v                                              |
[1 Ingestion]  inspeksi metadata (pyarrow) + validasi        |
              |  baca per file -> cast tipe -> unionByName   |
              v                                              |
BRONZE  data/processed/bronze/fhvhv/year=YYYY/month=M        |
              |                                              |
              v                                              |
[2 Cleaning]  aturan kualitas (1 pass) -> turunan -> dedup   |
              |   <---------------- ID zona valid -----------+
              v
SILVER  data/processed/silver/fhvhv_clean/year=/month=
              |
   +----------+-----------------+--------------------+------------------+
   v                            v                    v                  v
[3 Batch]                  [4 Streaming]        [5 ML]            [6 Optimasi]
 Q1..Q8 + SQL + UDF         silver 1 hari ->     fitur (sampel) -> broadcast, cache,
 join/pivot/window          N file kecil ->      LR vs RF (TVS/CV) pruning, coalesce
 -> GOLD + tabel + gambar   readStream window    K-Means zona (silhouette, PCA)
                            + watermark + join   -> models/
                            -> Parquet + tabel
   Airflow DAG: ingest >> cleaning >> batch_analytics >> model_training
```

## Keputusan desain dan alasannya

| Keputusan | Alasan |
|---|---|
| **Local mode** (`local[N]`, `driver.memory=8g`) | Docker tidak tersedia. Pada local mode driver dan executor satu JVM, sehingga `spark.executor.memory` tidak berlaku. |
| **Partisi `year`/`month`** (maks. 7 partisi) dan `repartition(n, year, month, tanggal)` saat menulis | Menghindari small files; tiap bulan menghasilkan beberapa file berukuran wajar; mendukung partition pruning. Baris di luar periode studi masuk `year=0/month=0`. |
| Baca **per file lalu cast** sebelum `unionByName` | Tipe kolom TLC dapat berubah antarbulan; membaca satu folder sekaligus dapat gagal (`Parquet column cannot be converted`). |
| **Nama kolom kanonik** di silver (`pickup_ts`, `pu_loc`, `fare`, ...) | Resolusi kolom aktual dilakukan SATU kali (`resolve_columns`); modul lain bebas dari asumsi nama kolom. |
| **Silver satu sumber kebenaran** | Batch, streaming, ML, dan clustering semuanya membaca silver sehingga angka konsisten. |
| Streaming dari **file source** data asli | Sesuai ketentuan tugas; file dimasukkan satu per satu (rename atomik), satu file = satu micro-batch. |
| Pelatihan ML pada **sampel acak** (`ml.target_rows`) | RAM 16 GB. Ukuran sampel dan alasannya wajib dilaporkan. Evaluasi pada test set terpisah. |
| Target default **`base_passenger_fare`** | Fitur: zona pickup/dropoff, jarak, jam, hari, weekend, provider. Fitur hasil perjalanan (durasi aktual, driver_pay, tips, tolls) dikecualikan (guard `assert_no_leakage`). `trip_miles` diasumsikan proksi jarak rute saat pemesanan. |
| Label cluster **heuristik** | Dibuat dari nilai ekstrem profil nyata; harus ditinjau manual. |

## Streaming: parameter

| Elemen | Nilai | Alasan |
|---|---|---|
| Event time | `pickup_ts` | Waktu kejadian perjalanan, bukan waktu pemrosesan |
| Window | tumbling 10 menit | Cukup halus untuk lonjakan jangka pendek, cukup besar agar zona tidak terlalu jarang (sparse) |
| Watermark | 15 menit | Toleransi keterlambatan; data diurutkan waktu sehingga tidak ada data terlambat, namun watermark tetap membatasi ukuran state |
| Output mode | `update` | Hanya window yang berubah per micro-batch; `append` baru memancarkan window setelah ditutup watermark |
| Sink | `foreachBatch` -> Parquet (append) + cetak ringkasan | Memungkinkan ringkasan per batch dan keluaran persisten |
| Checkpoint | `data/checkpoint/` | Menyimpan offset dan state; direset tiap simulasi (`streaming.reset_checkpoint`) |
| Stream-static join | Taxi Zone Lookup (broadcast) | Menambahkan nama zona dan borough |

Catatan: Spark menjalankan micro-batch kosong tambahan setelah batch berisi untuk memajukan watermark; batch kosong tidak dihitung di laporan.

## Pembatasan yang perlu dinyatakan di laporan
* Seluruh pengukuran waktu adalah sekali jalan pada mesin tertentu; ulangi 2-3 kali pada data penuh.
* Jam pickup adalah jam dinding NYC (timestamp TLC tidak membawa zona waktu); sesi Spark diset UTC hanya sebagai label.
* Deteksi lonjakan memakai slot (zona, tanggal, jam) yang punya >= 1 perjalanan; slot kosong tidak dihitung.
