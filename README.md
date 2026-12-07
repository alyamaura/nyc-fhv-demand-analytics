# NYC Mobility Intelligence
**Big Data Analytics for Ride Demand, Fare Prediction, and Demand Clustering**

> *Dari jutaan perjalanan Uber/Lyft menjadi keputusan operasional: di mana, kapan, dan berapa.*

Proyek Akhir **Pemrograman untuk Big Data (SD-3339C)** - pipeline Big Data end-to-end berbasis **PySpark 3.5** pada dataset
**NYC TLC High Volume For-Hire Vehicle (FHVHV), Januari-Juni 2026**: ingestion -> cleaning -> batch analytics -> streaming ->
machine learning (MLlib) -> optimasi -> orkestrasi (Airflow) -> insight bisnis.

* Nama repositori yang disarankan: `nyc-mobility-intelligence`
* Deskripsi GitHub (siap tempel): *PySpark pipeline for NYC TLC FHVHV (Uber/Lyft) trips: batch analytics, Structured Streaming, MLlib fare regression, K-Means zone clustering, and Airflow orchestration.*
* Topik: `pyspark` `big-data` `spark-mllib` `structured-streaming` `airflow` `nyc-tlc`

---

## 0. Status pengujian (BACA DULU - jujur dan terperinci)

| Tingkat | Status | Keterangan |
|---|---|---|
| 1. Kode dibuat | Selesai | Seluruh modul, script, notebook, DAG, dokumen |
| 2. Syntax diperiksa | Selesai | Seluruh `.py` di-compile; seluruh `.ipynb` divalidasi dengan `nbformat` |
| 3. Diuji dengan **sampel sintetis** | Selesai | Pipeline penuh (ingestion -> cleaning -> batch -> streaming -> optimasi -> fitur -> ML -> clustering) dijalankan di sandbox: Python 3.12, **JDK 17**, PySpark 3.5.10, pandas 2.2.3, pyarrow 17. 15 unit test lulus. Keempat notebook dieksekusi penuh (profil `sample`) tanpa error.  DAG diimpor oleh Airflow 2.9.3 (`DagBag`: 0 error, dependency benar) dan keempat task dijalankan dengan `airflow tasks test` (semua SUCCESS); `airflow dags test` satu kali jalan penuh tidak sempat dituntaskan di sandbox (proses latar belakang dihentikan), jadi urutan antar-task terbukti lewat struktur DAG, bukan satu run utuh. |
| 4. Dijalankan pada **dataset penuh FHVHV 2026** | **BELUM** | Dataset Anda tidak tersedia bagi pembuat project. **Belum ada satu pun angka, grafik, atau insight dari data asli.** Anda yang menjalankannya. |

Konsekuensi penting:
* Data sintetis (`data/sample/synthetic/`) hanya menguji **mekanik** pipeline (aturan cleaning, join, window, streaming, dll.). Seluruh hasil profil `sample` **tidak bermakna** dan **tidak boleh** masuk laporan; gambar profil ini diberi watermark "DATA SINTETIS".
* Kinerja pada data penuh (ratusan juta baris) di laptop 16 GB **belum diukur**. Parameter awal (`driver_memory=8g`, `shuffle_partitions=48`, pelatihan pada sampel 1 juta baris) adalah titik awal yang masuk akal, bukan hasil pengukuran. Strategi bertahap ada di bagian 6.
* Ambang cleaning (`config.yaml > cleaning`) bersifat awal; sesuaikan setelah membaca laporan kualitas data nyata.

---

## 1. Struktur repositori

```
nyc-mobility-intelligence/
├── README.md  requirements.txt  requirements-airflow.txt  .gitignore  .env.example  run_project.bat
├── config/config.yaml               # SEMUA konfigurasi (path, Spark, aturan cleaning, streaming, ML) + profil
├── data/
│   ├── raw/                         # TARUH DATASET DI SINI (tidak di-commit)
│   ├── processed/                   # bronze / silver / gold / fitur ML (dibuat pipeline)
│   ├── streaming_input/ streaming_output/ checkpoint/
│   └── sample/synthetic/            # data SINTETIS kecil untuk uji mekanik (~3,7 MB)
├── notebooks/  01_ingest_parquet  02_batch_analytics  03_streaming  04_mllib   (.ipynb, tanpa output)
├── src/        spark_session  data_ingestion  data_cleaning  batch_analytics  streaming
│               feature_engineering  model_training  clustering  optimization  visualization  utils  cli
├── scripts/    run_ingestion run_cleaning run_batch run_streaming run_features run_ml run_clustering
│               run_optimization run_pipeline | env_check download_lookup make_sample_data generate_report
├── dags/pipeline_dag.py             # Airflow: ingest >> cleaning >> batch_analytics >> model_training
├── models/  outputs/{tables,figures,metrics}/
├── report/  laporan.md (templat)  laporan.pdf (templat)  slides.pptx (templat)  slides.pdf (templat)
├── docs/    architecture.md  data_dictionary.md  ai_usage.md  troubleshooting.md
└── tests/   test_data_cleaning  test_feature_engineering  test_utils
```

## 2. Dataset dan penempatan

* Sumber resmi: <https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page> (High Volume For-Hire Vehicle Trip Records, format Parquet).
* Letakkan **6 file** di `data/raw/` dengan nama `fhvhv_tripdata_2026-01.parquet` ... `fhvhv_tripdata_2026-06.parquet`.
  Jika nama/lokasi berbeda, ubah `paths.raw_dir` dan `paths.raw_glob` di `config/config.yaml` (atau `NYC_RAW_DIR` di `.env`).
* Taxi Zone Lookup: `python scripts/download_lookup.py` (atau unduh manual -> `data/raw/taxi_zone_lookup.csv`).
* **Jangan commit dataset ke GitHub** (`.gitignore` sudah mencegahnya).
* Pipeline **tidak mengasumsikan nama kolom**: schema aktual dibaca dari file, dicocokkan lewat `columns` di `config.yaml`, dan berhenti dengan pesan jelas jika kolom wajib tidak ada. Hasil inspeksi tersimpan di `outputs/metrics/ingestion_report.json`.

## 3. Persyaratan

| Komponen | Versi |
|---|---|
| Python | **3.10, 3.11, atau 3.12** |
| Java (JDK) | **17 (disarankan)**; 8/11 juga didukung Spark 3.5. *Hindari JDK 21* untuk Pandas UDF/`toPandas` (masalah Arrow) |
| PySpark | 3.5.x (`requirements.txt`) |
| RAM | 16 GB (lihat bagian 6) |
| Disk kosong | >= 40 GB (bronze + silver + spill shuffle) |
| OS | **Linux / macOS / Windows + WSL2 (disarankan)**; Windows native bisa untuk notebook 01-04 tetapi butuh `winutils` (lihat `docs/troubleshooting.md`) |
| Docker | **Tidak diperlukan** |

## 4. Instalasi (tanpa Docker)

```bash
# Linux / macOS / WSL2
python3 -m venv .venv && source .venv/bin/activate
pip install --upgrade pip && pip install -r requirements.txt
python -m ipykernel install --user --name nyc-mobility --display-name "Python (nyc-mobility)"
cp .env.example .env            # ubah bila perlu
python scripts/env_check.py     # periksa Python, Java, RAM, disk, Spark, tulis-baca Parquet
```

```bat
:: Windows (CMD). Prasyarat: Python + JDK 17 terpasang, JAVA_HOME terisi
run_project.bat setup
run_project.bat check
```

Jalankan `env_check.py` di **setiap perangkat anggota**. Hasil yang diharapkan: `HASIL: SIAP`.

## 5. Konfigurasi

* **`config/config.yaml`** - sumber tunggal konfigurasi. Path semuanya relatif terhadap root project.
* **`.env`** (opsional) - menimpa nilai penting: `NYC_PROFILE`, `NYC_RAW_DIR`, `SPARK_DRIVER_MEMORY`, `SPARK_CORES`, `SPARK_SHUFFLE_PARTITIONS`, `SPARK_LOCAL_DIR`.
* **Profil** (flag `--profile`, atau `NYC_PROFILE`):

| Profil | Data | Gunanya |
|---|---|---|
| `default` | Seluruh dataset penuh | Hasil akhir untuk laporan |
| `dev` | Data asli, **1 file + sampel 5%**, folder terpisah (`*_dev`) | Mengembangkan/mengecek kode dengan cepat di laptop |
| `sample` | Data **sintetis** (`data/sample/synthetic`), folder `*_sample` | Uji mekanik tanpa dataset; **hasil tidak bermakna** |

## 6. Cara menjalankan

### 6.1 Urutan yang disarankan (laptop 16 GB)
1. `python scripts/env_check.py`
2. `python scripts/download_lookup.py`
3. `python scripts/run_pipeline.py --profile dev` - memastikan seluruh tahap jalan pada **data asli kecil** (beberapa menit).
4. Periksa `outputs_dev/` dan perbaiki konfigurasi/ambang bila perlu.
5. `python scripts/run_pipeline.py --with-optimization` - **data penuh**. Jalankan satu pekerjaan berat dalam satu waktu; tutup aplikasi lain.
6. `python scripts/run_streaming.py` (atau `--with-streaming` pada pipeline) untuk demo streaming.
7. `python scripts/generate_report.py` -> `report/laporan_generated.md` (angka diisi otomatis dari hasil nyata).

Bila memori kurang: kecilkan `ml.target_rows`, `ml.rf_max_depth`, `SPARK_CORES`, atau naikkan `SPARK_DRIVER_MEMORY` (maks ~60% RAM). Gunakan `SPARK_LOCAL_DIR` pada disk berkapasitas besar.

### 6.2 Per tahap (script)
| Tahap | Perintah | Output utama |
|---|---|---|
| Ingestion | `python scripts/run_ingestion.py` | bronze terpartisi, `ingestion_report.json` |
| Cleaning | `python scripts/run_cleaning.py` | silver, `cleaning_report.json` |
| Batch analytics | `python scripts/run_batch.py` | tabel Q1-Q8, SQL, UDF benchmark, gambar, gold |
| Streaming | `python scripts/run_streaming.py` | `streaming_*.csv`, `streaming_report.json` |
| Fitur ML | `python scripts/run_features.py` | `data/processed/ml/features_sample` |
| Regresi MLlib | `python scripts/run_ml.py` | `ml_regression_*.csv`, `models/best_regression_*` |
| Clustering | `python scripts/run_clustering.py` | `kmeans_*.csv`, `models/kmeans_zones` |
| Optimasi | `python scripts/run_optimization.py` | `optimization_summary.csv`, `explain_opt_*.txt` |
| Cek serah terima / kelengkapan | `python scripts/check_silver.py` ; `python scripts/check_outputs.py --stage <tahap\|all>` | ringkasan OK/HILANG |
| Semua | `python scripts/run_pipeline.py [--from-stage X] [--to-stage Y] [--with-streaming] [--with-optimization] [--dry-run]` | `pipeline_summary.json` |

Semua script menerima `--profile`, `--config`, `--max-files`, `--sample-fraction`. Pipeline berhenti pada tahap pertama yang gagal.

### 6.3 Notebook
```bash
jupyter lab --notebook-dir=notebooks      # atau: run_project.bat notebook
```
Jalankan **berurutan**: `01` (bronze) -> `02` (silver + analytics) -> `03` (streaming) -> `04` (MLlib). Notebook 03 dan 04 mandiri selama silver sudah ada. Setiap notebook memuat sel setup, penjelasan, dan kolom **[TULIS]** untuk interpretasi Anda. Notebook dikirim **tanpa output**; jalankan sendiri agar hasilnya berasal dari data Anda. Variabel `PROFILE` di sel pertama memilih profil.

### 6.4 Streaming
```bash
python scripts/run_streaming.py
```
Satu hari data silver dipotong menjadi `streaming.num_files` file kecil (urut waktu) lalu dimasukkan satu per satu ke `data/streaming_input/`; setiap file = 1 micro-batch (cetak top zona). Window 10 menit, watermark 15 menit, output mode `update`, sink `foreachBatch` -> Parquet, checkpoint `data/checkpoint/`. Penjelasan parameter: `docs/architecture.md`. Atur hari dengan `streaming.start_date`.

### 6.5 Machine learning
```bash
python scripts/run_features.py && python scripts/run_ml.py && python scripts/run_clustering.py
```
Target default `base_passenger_fare` (`ml.target`; alternatif `duration_min`). Fitur hasil perjalanan dikecualikan (guard anti-leakage). Pelatihan pada sampel acak `ml.target_rows`; **laporkan ukuran sampel dan alasannya**.

### 6.6 Airflow (tanpa Docker)
Airflow **tidak didukung di Windows native**. Gunakan Linux/macOS/WSL2. Pasang di virtual environment **terpisah**:
```bash
python3.11 -m venv .venv-airflow && source .venv-airflow/bin/activate
export AIRFLOW_HOME="$(pwd)/airflow_home"
AIRFLOW_VERSION=2.9.3
PYTHON_VERSION="$(python -c 'import sys;print(f"{sys.version_info.major}.{sys.version_info.minor}")')"
pip install "apache-airflow==${AIRFLOW_VERSION}" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"
export AIRFLOW__CORE__DAGS_FOLDER="$(pwd)/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export NYC_PROJECT_DIR="$(pwd)"
export NYC_PYTHON="$(pwd)/.venv/bin/python"     # Python yang memiliki PySpark
# export NYC_PROFILE=dev                         # uji dengan data asli kecil
airflow standalone                               # SQLite + SequentialExecutor; catat password admin di terminal
# terminal lain (venv yang sama + variabel di atas):
airflow dags trigger nyc_mobility_intelligence
```
DAG: `ingest >> cleaning >> batch_analytics >> model_training` (task terakhir menjalankan fitur -> regresi -> K-Means). Setiap task memanggil script project yang sama.
**Keterbatasan (nyatakan di laporan):** mode `standalone` memakai SQLite dan `SequentialExecutor` (task berurutan, bukan produksi); `schedule=None` (manual). Bila Airflow tidak dapat dijalankan sama sekali, `scripts/run_pipeline.py` menjalankan dependensi yang sama, tetapi **bukan pengganti** scheduler/UI/monitoring Airflow; jelaskan hal ini secara transparan.

## 7. Output

`outputs/tables/*.csv` (tabel), `outputs/figures/*.png`, `outputs/metrics/*.json` (laporan tiap tahap) dan `explain_*.txt` (execution plan), `models/` (model tersimpan), `logs/pipeline.log`.

## 8. Pembagian tugas anggota (usulan awal - sesuaikan dengan kesepakatan)

| Anggota | Peran | Tanggung jawab teknis | Deliverable |
|---|---|---|---|
| Alya Maura Raditha | Data Engineering Lead | Setup environment, ingestion, cleaning, optimasi, struktur repo | `01_ingest_parquet.ipynb`, `src/data_ingestion.py`, `src/data_cleaning.py`, `src/optimization.py`, bagian laporan 2-5 dan 9 |
| M. Ragil Rizki Mulya | Analytics & Streaming Lead | Batch analytics (Q1-Q7, SQL, UDF), streaming | `02_batch_analytics.ipynb`, `03_streaming.ipynb`, `src/batch_analytics.py`, `src/streaming.py`, laporan 6-7 |
| Dwi Sri Yanti Manullang | ML & Orchestration Lead | MLlib regresi, K-Means, Airflow DAG | `04_mllib.ipynb`, `src/feature_engineering.py`, `src/model_training.py`, `src/clustering.py`, `dags/pipeline_dag.py`, laporan 8 |
| Bersama | - | Insight, rekomendasi, laporan, slide, demo | `report/`, README akhir |

Bukti kontribusi: kerja pada **branch sendiri** (`feature/ingest-cleaning`, `feature/analytics-streaming`, `feature/ml-orchestration`), merge lewat Pull Request, pesan commit konsisten (`feat(ingest): ...`).
Karena eksekusi data penuh berat, jalankan **bergiliran pada satu mesin utama** (Linux/macOS/WSL2 bila ada); pengembangan kode memakai `--profile dev` di laptop masing-masing. Bagikan silver lewat penyimpanan cloud/flash disk, **bukan** GitHub.

## 9. Pengujian
```bash
python -m pytest -q tests      # 15 unit test (cleaning, fitur/leakage, utilitas)
```

## 10. Dokumentasi lain
**`docs/panduan_anggota.md` (panduan langkah demi langkah untuk 3 anggota)** - `docs/architecture.md` (arsitektur & alasan desain) - `docs/data_dictionary.md` - `docs/troubleshooting.md` - `docs/ai_usage.md` (**wajib dilengkapi kelompok**).
