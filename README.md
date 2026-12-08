# NYC Mobility Intelligence

**Big Data Analytics for Ride Demand, Fare Prediction, and Demand Clustering**

Proyek ini mengolah data perjalanan *High Volume For-Hire Vehicle* (FHVHV) dari New York City Taxi and Limousine Commission (NYC TLC) untuk menghasilkan analisis permintaan perjalanan, perbandingan pola mobilitas, simulasi pemrosesan data streaming, serta pemodelan prediksi dan pengelompokan zona.

Proyek dikembangkan sebagai implementasi pipeline Big Data menggunakan **Apache Spark melalui PySpark 3.5**, mulai dari pengambilan data hingga penyusunan insight yang dapat digunakan sebagai bahan pertimbangan operasional.

> Dari data perjalanan Uber dan Lyft, proyek ini menganalisis di mana dan kapan permintaan perjalanan meningkat serta bagaimana pola perjalanan dapat dimanfaatkan untuk mendukung keputusan operasional.

## Gambaran Proyek

| Informasi | Keterangan |
|---|---|
| Nama proyek | NYC Mobility Intelligence |
| Mata kuliah | Pemrograman untuk Big Data (SD-3339C) |
| Dataset | NYC TLC High Volume For-Hire Vehicle (FHVHV) Trip Records |
| Periode data | Januari–Juni 2026 |
| Format data | Parquet |
| Teknologi utama | Python, PySpark 3.5, Spark SQL, Spark Structured Streaming, Spark MLlib |
| Orkestrasi | Apache Airflow |
| Fokus analisis | Permintaan perjalanan, analisis batch, streaming, prediksi tarif, dan clustering zona |

## Fitur dan Ruang Lingkup

Pipeline proyek terdiri atas beberapa tahap yang saling terhubung:

1. **Data ingestion** — membaca file FHVHV berformat Parquet, memeriksa struktur kolom, dan menyimpan data ke lapisan awal (*bronze*).
2. **Data cleaning** — menangani data yang tidak sesuai dengan aturan kualitas data dan menghasilkan data bersih pada lapisan *silver*.
3. **Batch analytics** — menganalisis permintaan perjalanan berdasarkan zona dan waktu, membandingkan pola perjalanan, serta mengidentifikasi periode dengan aktivitas tinggi.
4. **Structured Streaming** — mensimulasikan aliran data perjalanan secara bertahap menggunakan micro-batch dan menganalisis perubahan permintaan berdasarkan zona.
5. **Feature engineering** — membentuk fitur yang diperlukan untuk proses pemodelan.
6. **Machine learning** — membangun model regresi menggunakan Spark MLlib untuk memperkirakan tarif perjalanan.
7. **Zone clustering** — menggunakan K-Means untuk mengelompokkan zona berdasarkan karakteristik permintaannya.
8. **Optimization** — mengevaluasi rencana eksekusi Spark dan menerapkan pengaturan pemrosesan yang sesuai.
9. **Orchestration** — mengatur urutan eksekusi pipeline menggunakan Apache Airflow.

## Teknologi yang Digunakan

| Teknologi | Penggunaan |
|---|---|
| Python 3.10–3.12 | Bahasa pemrograman utama |
| Apache Spark / PySpark 3.5.x | Pemrosesan data terdistribusi |
| Spark SQL | Analisis dan transformasi data |
| Spark Structured Streaming | Pemrosesan data berbasis micro-batch |
| Spark MLlib | Regresi dan clustering |
| Pandas dan PyArrow | Pendukung pengolahan serta pertukaran data |
| Apache Airflow 2.9.3 | Orkestrasi pipeline |
| Jupyter Notebook | Eksplorasi dan dokumentasi analisis |
| pytest | Pengujian unit |

## Struktur Direktori

```text
nyc-mobility-intelligence/
├── config/
│   └── config.yaml
├── data/
│   ├── raw/
│   ├── processed/
│   ├── streaming_input/
│   ├── streaming_output/
│   ├── checkpoint/
│   └── sample/
│       └── synthetic/
├── notebooks/
│   ├── 01_ingest_parquet.ipynb
│   ├── 02_batch_analytics.ipynb
│   ├── 03_streaming.ipynb
│   └── 04_mllib.ipynb
├── src/
│   ├── spark_session.py
│   ├── data_ingestion.py
│   ├── data_cleaning.py
│   ├── batch_analytics.py
│   ├── streaming.py
│   ├── feature_engineering.py
│   ├── model_training.py
│   ├── clustering.py
│   ├── optimization.py
│   ├── visualization.py
│   ├── utils.py
│   └── cli.py
├── scripts/
│   ├── run_ingestion.py
│   ├── run_cleaning.py
│   ├── run_batch.py
│   ├── run_streaming.py
│   ├── run_features.py
│   ├── run_ml.py
│   ├── run_clustering.py
│   ├── run_optimization.py
│   ├── run_pipeline.py
│   ├── env_check.py
│   ├── download_lookup.py
│   ├── make_sample_data.py
│   └── generate_report.py
├── dags/
│   └── pipeline_dag.py
├── models/
├── outputs/
│   ├── tables/
│   ├── figures/
│   └── metrics/
├── report/
├── docs/
├── tests/
├── requirements.txt
├── requirements-airflow.txt
├── .env.example
├── .gitignore
├── run_project.bat
└── README.md
```

**Keterangan direktori utama:**

- `config/` menyimpan konfigurasi pipeline, termasuk lokasi data, pengaturan Spark, aturan cleaning, streaming, dan machine learning.
- `data/raw/` menyimpan dataset asli yang digunakan sebagai input.
- `data/processed/` menyimpan hasil pemrosesan pada setiap tahap pipeline.
- `data/sample/synthetic/` berisi data sintetis berukuran kecil untuk pengujian alur program.
- `notebooks/` berisi notebook untuk menjalankan dan memahami tahapan analisis.
- `src/` berisi modul utama untuk pemrosesan data, analisis, streaming, pemodelan, dan optimasi.
- `scripts/` berisi script untuk menjalankan setiap tahap maupun keseluruhan pipeline.
- `dags/` berisi definisi workflow Apache Airflow.
- `models/` menyimpan model machine learning yang dihasilkan.
- `outputs/` menyimpan tabel, visualisasi, dan metrik hasil pemrosesan.
- `report/` berisi dokumen laporan proyek.
- `docs/` berisi dokumentasi teknis dan panduan penggunaan.
- `tests/` berisi pengujian unit.

## Dataset

Dataset yang digunakan adalah **NYC TLC High Volume For-Hire Vehicle (FHVHV) Trip Records** periode Januari sampai Juni 2026. Data tersedia dalam format Parquet melalui situs resmi NYC TLC:

[NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)

### Penempatan dataset

Simpan enam file bulanan pada direktori `data/raw/` dengan pola nama berikut:

```text
data/raw/
├── fhvhv_tripdata_2026-01.parquet
├── fhvhv_tripdata_2026-02.parquet
├── fhvhv_tripdata_2026-03.parquet
├── fhvhv_tripdata_2026-04.parquet
├── fhvhv_tripdata_2026-05.parquet
└── fhvhv_tripdata_2026-06.parquet
```

Data referensi zona taksi (*Taxi Zone Lookup*) digunakan untuk menghubungkan kode lokasi perjalanan dengan informasi zona. File referensi dapat diunduh melalui script:

```bash
python scripts/download_lookup.py
```

Simpan file hasil unduhan sebagai `data/raw/taxi_zone_lookup.csv`. Apabila dataset disimpan pada lokasi atau menggunakan pola nama yang berbeda, sesuaikan pengaturan `paths.raw_dir` dan `paths.raw_glob` pada `config/config.yaml`.

Dataset asli tidak disertakan dalam repository agar ukuran repository tetap terkendali dan hak penggunaan data tetap diperhatikan. File pada `data/raw/` juga dikecualikan dari Git melalui `.gitignore`.

### Pemeriksaan struktur data

Pipeline membaca skema dari file Parquet dan mencocokkan kolom yang tersedia dengan konfigurasi pada `config/config.yaml`. Jika kolom wajib tidak ditemukan, proses akan dihentikan dengan pesan kesalahan. Informasi hasil pemeriksaan ingestion disimpan pada `outputs/metrics/ingestion_report.json`.

## Persyaratan Sistem

| Komponen | Persyaratan |
|---|---|
| Python | 3.10, 3.11, atau 3.12 |
| Java | JDK 17 disarankan |
| PySpark | 3.5.x |
| RAM | Disarankan minimal 16 GB |
| Ruang penyimpanan | Disarankan tersedia minimal 40 GB |
| Sistem operasi | Linux, macOS, atau Windows dengan WSL2 |
| Docker | Tidak diperlukan |

Penggunaan JDK 17 direkomendasikan untuk menjaga kompatibilitas lingkungan Spark. Pada Windows, WSL2 menjadi pilihan yang disarankan untuk menjalankan keseluruhan workflow, khususnya bagian Airflow. Penggunaan Windows native dapat dilakukan untuk pengembangan dan notebook dengan penyesuaian lingkungan Hadoop/`winutils` apabila diperlukan.

## Instalasi dan Persiapan Lingkungan

### Linux, macOS, atau WSL2

Jalankan perintah berikut dari direktori utama repository:

```bash
python3 -m venv .venv
source .venv/bin/activate

python -m pip install --upgrade pip
pip install -r requirements.txt

python -m ipykernel install --user \
  --name nyc-mobility \
  --display-name "Python (nyc-mobility)"

cp .env.example .env
python scripts/env_check.py
```

### Windows (Command Prompt)

Pastikan Python dan JDK 17 sudah terpasang serta variabel `JAVA_HOME` telah diarahkan ke direktori instalasi JDK. Kemudian jalankan:

```bat
run_project.bat setup
run_project.bat check
```

Pemeriksaan lingkungan dilakukan untuk memastikan Python, Java, Spark, dan kebutuhan dasar pemrosesan Parquet dapat digunakan. Jalankan pemeriksaan tersebut pada perangkat yang akan digunakan untuk menjalankan proyek.

## Konfigurasi

Konfigurasi utama proyek berada pada `config/config.yaml`. Pengaturan di dalamnya mencakup lokasi dataset, konfigurasi Spark, aturan cleaning, pengaturan streaming, serta parameter machine learning.

File `.env` dapat digunakan untuk menyesuaikan konfigurasi lingkungan tanpa mengubah file konfigurasi utama. Variabel yang tersedia antara lain:

| Variabel | Fungsi |
|---|---|
| `NYC_PROFILE` | Memilih profil eksekusi |
| `NYC_RAW_DIR` | Menentukan direktori dataset mentah |
| `SPARK_DRIVER_MEMORY` | Mengatur memori Spark driver |
| `SPARK_CORES` | Mengatur jumlah core yang digunakan |
| `SPARK_SHUFFLE_PARTITIONS` | Mengatur jumlah partisi shuffle |
| `SPARK_LOCAL_DIR` | Menentukan direktori penyimpanan sementara Spark |

### Profil eksekusi

| Profil | Sumber data | Penggunaan |
|---|---|---|
| `default` | Dataset asli yang tersedia | Pemrosesan dataset untuk menghasilkan output analisis |
| `dev` | Data asli dengan cakupan terbatas | Pengembangan dan pengujian pada sebagian data |
| `sample` | Data sintetis di `data/sample/synthetic/` | Pengujian alur program tanpa dataset asli |

Profil `dev` menggunakan satu file dan sampel data sesuai pengaturan proyek. Profil `sample` ditujukan untuk menguji mekanisme pipeline. Hasil dari data sintetis tidak merepresentasikan kondisi perjalanan sebenarnya dan tidak digunakan sebagai temuan analisis.

## Menjalankan Proyek

### 1. Pemeriksaan lingkungan dan data referensi

```bash
python scripts/env_check.py
python scripts/download_lookup.py
```

### 2. Menjalankan pipeline

Untuk pengujian awal menggunakan sebagian dataset asli:

```bash
python scripts/run_pipeline.py --profile dev
```

Setelah konfigurasi dan hasil tahap awal sesuai, pipeline dapat dijalankan menggunakan profil `default`:

```bash
python scripts/run_pipeline.py --profile default --with-optimization
```

Pemrosesan dataset penuh dapat membutuhkan waktu, memori, dan ruang penyimpanan yang besar. Pada perangkat dengan RAM terbatas, jalankan proses secara bertahap dan hindari menjalankan beberapa pekerjaan Spark yang berat secara bersamaan.

Untuk menjalankan pipeline dengan streaming:

```bash
python scripts/run_pipeline.py --profile default --with-streaming
```

Opsi streaming dan optimasi juga dapat digunakan bersama sesuai kebutuhan perangkat.

### 3. Menjalankan setiap tahap secara terpisah

Setiap proses dapat dijalankan secara mandiri melalui script berikut:

| Tahap | Perintah | Hasil utama |
|---|---|---|
| Ingestion | `python scripts/run_ingestion.py` | Data bronze dan laporan ingestion |
| Cleaning | `python scripts/run_cleaning.py` | Data silver dan laporan cleaning |
| Batch analytics | `python scripts/run_batch.py` | Tabel analisis, visualisasi, dan data gold |
| Streaming | `python scripts/run_streaming.py` | Hasil micro-batch dan laporan streaming |
| Feature engineering | `python scripts/run_features.py` | Dataset fitur untuk machine learning |
| Regresi | `python scripts/run_ml.py` | Hasil evaluasi dan model regresi |
| Clustering | `python scripts/run_clustering.py` | Hasil pengelompokan zona |
| Optimasi | `python scripts/run_optimization.py` | Ringkasan optimasi dan execution plan |

Untuk menjalankan seluruh proses melalui satu script:

```bash
python scripts/run_pipeline.py
```

Script pipeline juga menyediakan opsi untuk menentukan tahap awal dan akhir, memilih profil, menjalankan streaming, menjalankan optimasi, atau melakukan simulasi eksekusi melalui `--dry-run`. Gunakan `--help` untuk melihat opsi yang tersedia:

```bash
python scripts/run_pipeline.py --help
```

### 4. Memeriksa hasil proses

Setelah pipeline dijalankan, pemeriksaan kelengkapan output dapat dilakukan menggunakan:

```bash
python scripts/check_silver.py
python scripts/check_outputs.py --stage all
```

Untuk memeriksa tahap tertentu, ganti `all` dengan nama tahap yang didukung oleh script.

## Menjalankan Notebook

Notebook disediakan untuk mempelajari dan menjalankan tahapan pipeline secara lebih terperinci.

```bash
jupyter lab --notebook-dir=notebooks
```

Urutan notebook yang digunakan:

| Notebook | Fokus |
|---|---|
| `01_ingest_parquet.ipynb` | Ingestion dan pembentukan data awal |
| `02_batch_analytics.ipynb` | Cleaning dan analisis batch |
| `03_streaming.ipynb` | Simulasi pemrosesan streaming |
| `04_mllib.ipynb` | Feature engineering, regresi, dan clustering |

Jalankan notebook sesuai urutan agar hasil dari tahap sebelumnya tersedia bagi tahap berikutnya. Notebook dikirim tanpa output eksekusi sehingga hasil yang tampil berasal dari proses yang dijalankan pada lingkungan dan dataset masing-masing.

## Implementasi Streaming

Pemrosesan streaming pada proyek ini menggunakan Spark Structured Streaming dengan pendekatan simulasi *file-based micro-batch*. Data dari satu hari pengamatan dibagi menjadi beberapa file berukuran lebih kecil, kemudian dimasukkan secara bertahap ke direktori `data/streaming_input/`.

Setiap file diproses sebagai satu micro-batch. Analisis dilakukan untuk mengamati perubahan permintaan perjalanan berdasarkan zona dan jendela waktu. Konfigurasi utama meliputi:

- Window analisis: 10 menit.
- Watermark: 15 menit.
- Output mode: `update`.
- Sink: `foreachBatch` dengan penyimpanan hasil ke Parquet.
- Checkpoint: `data/checkpoint/`.

Jumlah file micro-batch dan tanggal awal simulasi dapat diatur melalui `config/config.yaml`, termasuk parameter `streaming.num_files` dan `streaming.start_date`.

## Machine Learning

Tahap machine learning menggunakan Spark MLlib untuk membangun model regresi dan melakukan pengelompokan zona.

### Regresi

Target prediksi default adalah `base_passenger_fare`, sedangkan `duration_min` tersedia sebagai alternatif sesuai konfigurasi `ml.target`. Fitur disiapkan melalui proses feature engineering. Variabel yang hanya diketahui setelah perjalanan selesai dikecualikan dari fitur prediksi untuk mengurangi risiko *data leakage*.

Jumlah baris yang digunakan dalam pelatihan mengikuti parameter `ml.target_rows`. Ukuran data pelatihan dan alasan pemilihan sampel perlu dicantumkan ketika menginterpretasikan hasil model.

### Clustering

Algoritma K-Means digunakan untuk mengelompokkan zona berdasarkan karakteristik permintaan perjalanan. Hasil clustering disimpan dalam bentuk tabel dan model agar pola antarkelompok zona dapat dianalisis lebih lanjut.

Jalankan rangkaian proses machine learning dengan:

```bash
python scripts/run_features.py
python scripts/run_ml.py
python scripts/run_clustering.py
```

## Orkestrasi dengan Apache Airflow

Apache Airflow digunakan untuk mengatur urutan eksekusi pipeline. Lingkungan Airflow dipasang secara terpisah dari virtual environment utama proyek. Airflow tidak didukung pada Windows native; gunakan Linux, macOS, atau WSL2.

Contoh instalasi pada Linux/WSL2 menggunakan Python 3.11:

```bash
python3.11 -m venv .venv-airflow
source .venv-airflow/bin/activate

export AIRFLOW_HOME="$(pwd)/airflow_home"
export AIRFLOW_VERSION=2.9.3
export PYTHON_VERSION="$(python -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')"

pip install "apache-airflow==${AIRFLOW_VERSION}" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

export AIRFLOW__CORE__DAGS_FOLDER="$(pwd)/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export NYC_PROJECT_DIR="$(pwd)"
export NYC_PYTHON="$(pwd)/.venv/bin/python"

airflow standalone
```

Setelah Airflow aktif, buka terminal lain dengan lingkungan dan variabel yang sesuai, kemudian jalankan:

```bash
airflow dags trigger nyc_mobility_intelligence
```

Workflow DAG mengatur tahapan berikut:

```text
ingest
  >> cleaning
  >> batch_analytics
  >> model_training
```

Task `model_training` menjalankan rangkaian feature engineering, regresi, dan K-Means. Konfigurasi `standalone` menggunakan SQLite dan `SequentialExecutor`, sehingga eksekusi task dilakukan secara berurutan dan ditujukan untuk kebutuhan pengembangan atau demonstrasi, bukan konfigurasi produksi. DAG dijalankan secara manual karena `schedule=None`.

Jika Airflow tidak digunakan, pipeline tetap dapat dijalankan melalui `scripts/run_pipeline.py`. Namun, eksekusi melalui script tersebut tidak menyediakan fungsi scheduler, UI, dan monitoring seperti Airflow.

## Output Proyek

Hasil pemrosesan disimpan pada direktori berikut:

| Direktori | Isi |
|---|---|
| `outputs/tables/` | Tabel hasil analisis dan pemrosesan |
| `outputs/figures/` | Grafik dan visualisasi |
| `outputs/metrics/` | Laporan metrik dalam format JSON |
| `models/` | Model machine learning yang telah dilatih |
| `logs/` | Catatan proses pipeline |
| `data/processed/` | Data hasil ingestion, cleaning, dan transformasi |

Beberapa output juga mencakup laporan kualitas data, ringkasan pipeline, hasil streaming, serta *execution plan* Spark. Nama dan ketersediaan file mengikuti tahap yang berhasil dijalankan.

## Pembagian Tugas Tim

Pembagian tanggung jawab pengembangan proyek adalah sebagai berikut:

| Anggota | Peran | Tanggung jawab |
|---|---|---|
| Alya Maura Raditha | Data Engineering Lead | Persiapan lingkungan, ingestion, cleaning, optimasi, dan struktur repository |
| M. Ragil Rizki Mulya | Analytics & Streaming Lead | Batch analytics, Spark SQL, UDF, dan Structured Streaming |
| Dwi Sri Yanti Manullang | ML & Orchestration Lead | Feature engineering, regresi MLlib, K-Means, dan Airflow DAG |
| Seluruh anggota | Kolaborasi | Integrasi, evaluasi hasil, interpretasi insight, laporan, presentasi, dan demonstrasi |

Pengembangan dilakukan melalui branch masing-masing agar perubahan dapat dikelola dan diintegrasikan secara terstruktur. Perubahan dari setiap branch digabungkan ke branch utama melalui Pull Request. Dataset berukuran besar dan hasil pemrosesan yang tidak diperlukan untuk source code tidak disimpan di repository GitHub.

## Pengujian

Pengujian dilakukan untuk memastikan komponen program dan alur pemrosesan dapat dijalankan sesuai fungsinya. Pengujian unit tersedia pada direktori `tests/` dan dapat dijalankan menggunakan:

```bash
python -m pytest -q tests
```

Data sintetis pada `data/sample/synthetic/` digunakan untuk menguji mekanisme pipeline, seperti transformasi data, proses join, window streaming, dan alur machine learning. Data sintetis bukan pengganti dataset FHVHV asli.

Hasil pengujian menggunakan data sintetis maupun hasil eksekusi pada sebagian data perlu dibedakan dari hasil pemrosesan enam bulan dataset asli. Angka, grafik, metrik model, dan insight yang digunakan sebagai hasil analisis harus berasal dari eksekusi pada dataset yang digunakan dalam penelitian proyek.

## Dokumentasi

Dokumentasi pendukung tersedia pada direktori `docs/`:

| File | Isi |
|---|---|
| `architecture.md` | Arsitektur pipeline dan penjelasan desain |
| `data_dictionary.md` | Keterangan kolom dan struktur data |
| `troubleshooting.md` | Panduan penanganan kendala teknis |
| `ai_usage.md` | Dokumentasi penggunaan AI dalam pengembangan proyek |

Dokumen laporan dan materi presentasi disimpan pada direktori `report/`.

---

**NYC Mobility Intelligence**  
Proyek Akhir Pemrograman untuk Big Data (SD-3339C)
