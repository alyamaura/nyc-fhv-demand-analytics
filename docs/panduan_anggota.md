# Panduan Pengerjaan Kelompok (3 Anggota) - dari Pemasangan Tools sampai Pengumpulan

Panduan ini berurutan. Kerjakan fase demi fase; **jangan lanjut sebelum "gerbang" (gate) fase tersebut terpenuhi**.
Setiap langkah punya **[CEK]** (cara memastikan berhasil), dan bagian penting punya **[BUKTI]** (yang harus disimpan untuk laporan) dan **[RISIKO]**.

> **Status pengujian panduan ini.** Perintah Linux/macOS/WSL2 dan seluruh skrip project diuji di sandbox Linux (data sintetis).
> Perintah **Windows native** disusun dari dokumentasi resmi Python/Java/Hadoop/Git dan **belum diuji oleh penyusun**.
> Bila hasil Anda berbeda, baca pesan error, lalu `docs/troubleshooting.md`. Estimasi durasi **komputasi** pada data penuh **belum diukur**; catat waktu nyata Anda untuk laporan.

---

## 1. Peta pembagian kerja

| | **Anggota A - Alya** | **Anggota B - Ragil** | **Anggota C - Dwi** |
|---|---|---|---|
| Peran | Data Engineering Lead | Analytics & Streaming Lead | ML & Orchestration Lead |
| Tahap pipeline | Ingestion, cleaning, optimasi | Batch analytics (Q1-Q8, SQL, UDF), streaming | Fitur ML, regresi, K-Means, Airflow |
| Notebook | `01_ingest_parquet` | `02_batch_analytics`, `03_streaming` | `04_mllib` |
| Kode utama | `src/data_ingestion.py`, `data_cleaning.py`, `optimization.py` | `src/batch_analytics.py`, `streaming.py` | `src/feature_engineering.py`, `model_training.py`, `clustering.py`, `dags/pipeline_dag.py` |
| Bagian laporan | 2, 3, 4, 5, 9 + **perakit akhir laporan (PDF)** | 6, 7 + **perakit akhir slide** | 8, 11, 12 + README akhir + `docs/ai_usage.md` |
| Slide (templat) | 2, 3, 4, 5, 6, 11 (optimasi) | 7, 8, 14 (demo streaming) | 9, 10, 11 (Airflow), 13 |
| Bagian demo | Spark UI + partition pruning | Streaming langsung | Model/cluster + Airflow |
| Insight (bagian 10) | Insight dari kualitas data & pola zona | Insight dari pola jam/hari, provider, lonjakan | Insight dari model dan cluster |
| Mesin | Laptop yang memuat 6 file mentah | Laptop sendiri (menerima silver) | Laptop sendiri (menerima silver) + WSL2/Linux/macOS untuk Airflow |

**Mengapa seimbang dan terintegrasi:** A memegang beban komputasi awal tetapi hanya sekali; B dan C bisa bekerja **paralel** memakai data kecil (`--profile dev`) selagi A memproses data penuh. Setelah A menyerahkan **silver** (data bersih), B dan C menjalankan tahap penuh **bersamaan di laptop masing-masing**, jadi tidak ada antrean pada satu mesin.

### Alur ketergantungan

```
FASE 0 (semua)  tools + repo + env_check + uji sampel sintetis
      |
FASE 1 (A)      dev pipeline -> bagikan 1 file mentah -> ingestion penuh -> cleaning penuh -> SERAH TERIMA SILVER
FASE 2 (B, C)   paralel dengan fase 1: kerja pada profil dev (data asli kecil)
      |
GATE G3         B dan C menerima silver, check_silver cocok dengan angka A
      |
FASE 3 (A,B,C)  eksekusi data penuh PARALEL di laptop masing-masing
      |
FASE 4          PR digabung, outputs lengkap, laporan + slide + README
FASE 5          gladi demo, pengumpulan
```

### Gerbang (gate)

| Gate | Syarat | Penanggung jawab |
|---|---|---|
| G0 | Semua anggota: `env_check.py` = SIAP dan pipeline `--profile sample` sukses | Semua |
| G1 | Repo GitHub berdiri, semua anggota bisa push ke branch sendiri; dev pipeline A sukses | A |
| G2 | Ambang cleaning **dikunci**; ingestion + cleaning data penuh selesai; `check_silver.py` OK; total baris silver diumumkan | A |
| G3 | B dan C: `check_silver.py` memberi **total baris sama** dengan pengumuman A | B, C |
| G4 | Tiap anggota: `check_outputs.py` lengkap untuk tahapnya; PR sudah di-merge | Semua |
| G5 | Laporan <= 15 halaman (di luar lampiran), slide final, README diperbarui, gladi demo selesai | A, B, C |

---

## 2. FASE 0 - Persiapan bersama (SETIAP anggota, di laptop masing-masing)

### 0.1 Periksa laptop
- RAM >= 16 GB, disk kosong >= 40 GB (disarankan SSD). **[CEK]** Windows: `Ctrl+Shift+Esc` -> Performance -> Memory/Disk.
- Letakkan project di folder **pendek tanpa spasi**, mis. `C:\proyek\nyc-mobility-intelligence` (Linux/WSL: `~/proyek/`).
  **Jangan** di OneDrive/Google Drive/Dropbox (sinkronisasi data besar akan memperlambat dan merusak proses).

### 0.2 Pasang tools (urut)

| # | Tool | Versi | Sumber | Catatan |
|---|---|---|---|---|
| 1 | Python | **3.11** (3.10-3.12 boleh; **hindari 3.13+**) | python.org/downloads | Windows: centang **"Add python.exe to PATH"** |
| 2 | JDK | **17** (Temurin) | adoptium.net/temurin/releases (pilih versi 17) | Windows: pada installer aktifkan **"Set JAVA_HOME variable"** dan **"Add to PATH"**. Hindari JDK 21 |
| 3 | Git | terbaru | git-scm.com/downloads | Windows: Git for Windows |
| 4 | VS Code (opsional) | terbaru | code.visualstudio.com | Ekstensi: Python, Jupyter |
| 5 | pandoc (hanya **A**) | terbaru | pandoc.org/installing.html | Untuk mengubah laporan ke Word/PDF |
| 6 | 7-Zip (A, B, C) | terbaru | 7-zip.org | Untuk memindahkan folder silver (jangan pakai `Compress-Archive` untuk > 2 GB) |

**[CEK]** buka terminal **baru**, lalu:
```
python --version        -> Python 3.11.x
java -version           -> openjdk version "17.x.x"
git --version           -> git version 2.x
```
Windows: `echo %JAVA_HOME%` (CMD) atau `$env:JAVA_HOME` (PowerShell) harus menampilkan folder JDK 17.
**[RISIKO]** `python` tidak dikenal -> Python belum masuk PATH (pasang ulang dan centang opsi PATH). `java` tidak dikenal -> buka terminal baru atau pasang ulang dengan opsi PATH.

### 0.3 Pilih jalur eksekusi per laptop

| Jalur | Cocok untuk | Catatan |
|---|---|---|
| **Linux / macOS** | Anggota yang punya | Paling mulus |
| **Windows + WSL2** | Laptop Windows dengan virtualisasi aktif | Disarankan bila bisa (streaming dan Airflow lebih stabil) |
| **Windows native** | Laptop Windows tanpa WSL2 | Butuh `winutils` (langkah 0.3b). Airflow **tidak** bisa |

Karena Docker pada laptop Anda tidak dapat dipasang, **WSL2 mungkin juga tidak dapat** (keduanya butuh virtualisasi). Cek: Task Manager -> Performance -> CPU -> "Virtualization: Enabled". Bila `Disabled`, aktifkan di BIOS (jika diizinkan); bila tidak bisa, gunakan **Windows native**.
**Minimal satu anggota (disarankan C)** harus memiliki jalur Linux/macOS/WSL2 untuk Airflow. Bila tidak ada satu pun, lihat fallback di Fase C-6.

**0.3a WSL2** (PowerShell **Administrator**):
```powershell
wsl --install -d Ubuntu          # restart bila diminta; buat username/password Ubuntu
```
Batasi memori WSL (default 50% RAM = 8 GB, terlalu kecil). Buat file `C:\Users\<nama>\.wslconfig`:
```
[wsl2]
memory=12GB
processors=4
```
lalu `wsl --shutdown` dan buka Ubuntu lagi. Di dalam Ubuntu:
```bash
sudo apt update
sudo apt install -y python3-venv python3-pip openjdk-17-jdk git unzip
java -version                    # harus 17
mkdir -p ~/proyek && cd ~/proyek
```
Project **harus berada di filesystem WSL** (`~/proyek`), bukan `/mnt/c/...` (I/O sangat lambat).

**0.3b Windows native: winutils** (hanya jalur native; Spark butuh binary Hadoop untuk menulis Parquet/checkpoint):
1. Buat folder `C:\hadoop\bin`.
2. Unduh `winutils.exe` dan `hadoop.dll` versi Hadoop **3.3.x** ke folder itu. Sumber umum: repositori komunitas `cdarlint/winutils` di GitHub (folder `hadoop-3.3.x/bin`). Ini **bukan unduhan resmi Apache**; periksa sumbernya sendiri.
3. Environment Variables (Start -> "Edit the system environment variables"): `HADOOP_HOME = C:\hadoop`; tambahkan `C:\hadoop\bin` ke `Path`.
4. Buka terminal baru. **[CEK]** `winutils.exe` tampil teks usage (bukan "not recognized").

**macOS:** `brew install python@3.11 openjdk@17 git`; `export JAVA_HOME=$(/usr/libexec/java_home -v 17)`.

### 0.4 Git dan GitHub
Setiap anggota (sekali saja, pakai email yang sama dengan akun GitHub agar commit tercatat atas nama Anda):
```
git config --global user.name  "Nama Lengkap"
git config --global user.email "email-akun-github@contoh.com"
```
**Anggota A membuat repositori** (langkah 1-A1 di Fase 1). Anggota B dan C menunggu undangan, lalu `git clone`.

### 0.5 Ambil project, buat environment, pasang dependency
- **A:** ekstrak `NYC_Mobility_Intelligence_BigData_Project.zip` ke folder pendek (langkah A1 di bawah membuat repo dari sini).
- **B dan C:** setelah A mem-push, `git clone https://github.com/<akun-A>/nyc-mobility-intelligence.git`

Masuk ke folder project, lalu:

**Linux / macOS / WSL2**
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
python -m ipykernel install --user --name nyc-mobility --display-name "Python (nyc-mobility)"
cp .env.example .env
```
**Windows (CMD)** - cara paling singkat:
```
run_project.bat setup
```
**Windows (PowerShell)** - manual:
```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1      # bila ditolak: Set-ExecutionPolicy -Scope CurrentUser -ExecutionPolicy RemoteSigned
python -m pip install --upgrade pip
pip install -r requirements.txt
python -m ipykernel install --user --name nyc-mobility --display-name "Python (nyc-mobility)"
Copy-Item .env.example .env
```
**[CEK]** `pip list` memuat `pyspark 3.5.x`, `pandas 2.2.x`, `pyarrow`. Prompt terminal diawali `(.venv)`.
**Aturan:** setiap membuka terminal baru, **aktifkan `.venv` lebih dulu** (`source .venv/bin/activate` atau `.\.venv\Scripts\Activate.ps1`).

### 0.6 Atur `.env`
Buka `.env` dan sesuaikan (nilai awal untuk laptop 16 GB):
```
NYC_PROFILE=default
SPARK_DRIVER_MEMORY=8g
SPARK_CORES=4
SPARK_SHUFFLE_PARTITIONS=48
SPARK_LOCAL_DIR=            # isi mis. D:/spark_tmp atau /mnt/ssd/spark_tmp bila punya disk lain yang lega
```
Aturan memori: `SPARK_DRIVER_MEMORY` <= sekitar 60% RAM. Jika RAM bebas saat bekerja kurang dari 10 GB, turunkan ke `6g` dan `SPARK_CORES=3`.

### 0.7 Periksa environment dan uji pipeline sintetis (gerbang G0)
```
python scripts/env_check.py
```
**[CEK]** baris terakhir `HASIL: SIAP`, `Tulis/baca Parquet: True`, `toPandas (Arrow): OK`.
Lalu uji seluruh pipeline dengan **data sintetis** (hasilnya tidak bermakna; ini hanya menguji mesin Anda):
```
python scripts/run_pipeline.py --profile sample --with-streaming --with-optimization
```
**[CEK]** akhir keluaran: `Sukses: True` dan 8 tahap berstatus `OK`. Di sandbox penyusun (1 core, data sintetis) ini selesai ±5 menit.
```
python -m pytest -q tests          # 15 passed
```
**[BUKTI]** simpan tangkapan layar `HASIL: SIAP` dan `Sukses: True` masing-masing anggota (lampiran laporan: bukti kesiapan environment).

**[RISIKO] error umum Fase 0** (rinci di `docs/troubleshooting.md`):
| Gejala | Tindakan |
|---|---|
| `JAVA_HOME is not set` | Pasang JDK 17, buka terminal baru |
| `No module named 'distutils'` | `pip install setuptools` |
| Windows: error `winutils`/`HADOOP_HOME` | Ulangi 0.3b, buka terminal baru |
| `Python worker failed to connect back` | Pastikan `.venv` aktif |
| `OutOfMemoryError` pada sampel | Turunkan `SPARK_DRIVER_MEMORY`, tutup browser/aplikasi berat |

**Gerbang G0:** ketiga anggota melaporkan di grup: OS, jalur (native/WSL2/Linux/macOS), hasil `env_check`, hasil pipeline sample. Tentukan **siapa memiliki jalur Linux/macOS/WSL2** (untuk Airflow).

### 0.8 Aturan Git kelompok (berlaku seterusnya)
1. **Jangan pernah** commit data. `.gitignore` sudah mengecualikan `data/raw`, `data/processed*`, `models/`, `.env`, `.venv`. Sebelum commit: `git status` harus bersih dari file `.parquet`/data besar.
2. Satu branch per anggota: A `feature/ingest-cleaning`, B `feature/analytics-streaming`, C `feature/ml-orchestration`. **Jangan** push langsung ke `main`.
3. Siklus kerja:
```
git checkout main && git pull
git checkout feature/<nama-branch>        # pertama kali: git checkout -b feature/<nama-branch>
git pull --rebase origin main             # ambil perubahan terbaru
# ... bekerja ...
git add <file-spesifik>                   # hindari 'git add .' tanpa memeriksa git status
git commit -m "feat(batch): tambah q7 deteksi lonjakan"
git push -u origin feature/<nama-branch>
```
4. Buka **Pull Request** di GitHub; **anggota lain me-review** (minimal satu), lalu **Merge** (pakai "Create a merge commit" agar riwayat commit tiap anggota tetap terlihat).
5. Format pesan commit: `feat(ingest): ...`, `fix(cleaning): ...`, `docs(report): ...`, `test(...)`, `chore(...)`. Commit **kecil dan sering** (bukti kontribusi).
6. Edit file bersama dengan hati-hati: `config/config.yaml` hanya lewat PR dan diberitahukan di grup; `report/laporan.md` hanya **bagian milik sendiri**; `report/slides.pptx` **hanya dikomit oleh B** (lihat 6.2).
7. Hasil tahap data penuh (`outputs/tables`, `outputs/figures`, `outputs/metrics`) **di-commit oleh pemilik tahap**. Hasil `dev` dan `sample` otomatis diabaikan Git (folder `outputs_dev`, `outputs_sample`).
8. Notebook yang dikomit harus berisi output dari **data penuh (profil default)**, bukan dev atau sample.

---

## 3. FASE 1 - Anggota A (Alya): Data Engineering Lead

**Tujuan:** repo berdiri, data tervalidasi, bronze dan silver penuh selesai dan diserahkan ke B dan C, optimasi terdokumentasi.
**Output yang Anda miliki:** `01_ingest_parquet.ipynb` (dengan output data penuh), `outputs/*` untuk ingestion/cleaning/optimasi, bagian laporan 2-5 dan 9, perakitan laporan akhir.

### A1. Buat repositori dan push awal (gerbang G1, bagian 1)
1. GitHub -> **New repository** -> nama `nyc-mobility-intelligence` -> **Private** (tambahkan dosen sebagai collaborator bila diminta) -> **jangan** centang "Add a README".
2. Settings -> Collaborators -> undang B dan C (hak **Write**).
3. Di folder hasil ekstrak ZIP:
```
git init -b main
git add .
git status                       # PASTIKAN tidak ada data besar; data/sample/synthetic (3,7 MB) memang boleh
git commit -m "chore: initial project scaffold (disusun dengan bantuan Claude, lihat docs/ai_usage.md)"
git remote add origin https://github.com/<akun-A>/nyc-mobility-intelligence.git
git push -u origin main
git checkout -b feature/ingest-cleaning
```
**[CEK]** halaman GitHub menampilkan struktur folder; B dan C bisa `git clone`. Umumkan di grup: "Repo siap".

### A2. Letakkan data dan lookup
1. Salin 6 file ke `data/raw/` (`fhvhv_tripdata_2026-01.parquet` ... `-06.parquet`).
2. `python scripts/download_lookup.py` (atau unduh manual ke `data/raw/taxi_zone_lookup.csv`).

**[CEK]** `python scripts/env_check.py` -> baris `Dataset  : 6 file Parquet ... | lookup ada: True`.
Bila nama file berbeda, ubah `paths.raw_glob` di `config/config.yaml`.

### A3. Uji pada data asli kecil (profil dev) - gerbang G1
```
python scripts/run_pipeline.py --profile dev --to-stage cleaning
python scripts/check_silver.py --profile dev
```
Profil `dev` memakai 1 file (Januari) dan sampel 5%, jadi cepat. **[CEK]** `HASIL: SILVER SIAP DIPAKAI` dan di `outputs_dev/metrics/ingestion_report.json` terlihat schema aktual.
**[RISIKO]** `KeyError: Kolom untuk peran ... tidak ditemukan` -> nama kolom di data Anda berbeda. Buka `outputs_dev/metrics/schema_raw_per_file.json`, tambahkan nama kolom ke daftar `columns` di `config/config.yaml`, commit lewat PR, beri tahu B dan C.
**Umumkan** hasil schema aktual ke grup (B dan C bergantung pada ini).

### A4. Bagikan data kecil ke B dan C
Kirim **satu file** `fhvhv_tripdata_2026-01.parquet` (dan beri tahu cara mengunduh lookup: `python scripts/download_lookup.py`). B dan C menaruhnya di `data/raw/`. Dengan ini B dan C dapat bekerja pada profil `dev` **selagi Anda memproses data penuh**.

### A5. Inspeksi dan penetapan ambang cleaning (sebelum data penuh)
Ambang awal (`config.yaml > cleaning`) adalah tebakan masuk akal, **bukan fakta**. Lihat distribusi data asli dulu. Tempel sel ini pada notebook `01` (setelah bronze dev ada) atau jalankan di notebook baru dengan `PROFILE = "dev"`:
```python
from src.utils import processed_path
b = spark.read.parquet(str(processed_path(cfg, "bronze")))
display(b.select("trip_miles", "base_passenger_fare", "trip_time")      # ganti sesuai nama kolom aktual
         .summary("count", "min", "1%", "25%", "50%", "75%", "99%", "max").toPandas())
```
Putuskan ambang berdasarkan **bukti**: apakah `max_miles=100`, `max_fare=500`, durasi 60 detik - 6 jam masuk akal? Catat alasan setiap perubahan (masuk laporan bagian 5).
Bila mengubah ambang: PR kecil `fix(cleaning): sesuaikan ambang ...`, merge, lalu **kunci**. Setelah gerbang G2 ambang tidak boleh berubah tanpa kesepakatan, karena silver harus dibuat ulang dan dibagikan ulang.

### A6. Ingestion data penuh (notebook 01)
1. Pastikan: charger laptop terpasang, sleep dimatikan (Windows: `powercfg /change standby-timeout-ac 0`), aplikasi berat ditutup, disk kosong >= 40 GB.
2. Buka `jupyter lab --notebook-dir=notebooks`, pilih kernel **Python (nyc-mobility)**, buka `01_ingest_parquet.ipynb`. Pastikan `PROFILE = None`. Jalankan sel berurutan (Run All).
   Notebook 01 sudah memanggil `run_ingestion`; **jangan** menjalankan `run_ingestion.py` terpisah (menulis bronze dua kali).
3. Saat sel `run_ingestion` berjalan, buka **Spark UI** (`http://localhost:4040`).

**[CEK]** di output: `rows_match_raw_metadata: True`; `meets_min_rows` / `meets_min_gb` bernilai `True`; ada tabel baris per bulan (6 bulan); benchmark terisi; plan `explain` berisi `PartitionFilters`.
**[BUKTI]** simpan: (a) tabel inventaris file dan jumlah baris, (b) schema + drift, (c) perbandingan ukuran raw vs bronze, (d) benchmark (ulangi sel benchmark 2-3 kali, catat rata-rata bila dipakai), (e) **tangkapan layar Spark UI**: tab Jobs -> DAG job penulisan bronze, tab Stages (shuffle read/write), tab SQL (plan dengan `PartitionFilters`), tab Executors (memori).
**[RISIKO]** `OutOfMemoryError` -> turunkan `SPARK_CORES` ke 3 dan/atau naikkan `SPARK_DRIVER_MEMORY` (jika RAM bebas cukup); restart kernel setelah mengubah `.env`. Disk penuh -> isi `SPARK_LOCAL_DIR`.
Setelah selesai tulis interpretasi pada sel markdown bertanda **[TULIS]** di notebook.

### A7. Cleaning data penuh dan serah terima silver (gerbang G2 dan G3)
```
python scripts/run_cleaning.py
python scripts/check_silver.py
python scripts/check_outputs.py --stage ingestion
python scripts/check_outputs.py --stage cleaning
```
**[CEK]** `check_silver`: `HASIL: SILVER SIAP DIPAKAI`, 6 bulan 2026 terlihat, `cleaning_report.json ... COCOK`. `check_outputs`: `SEMUA LENGKAP`.
**[BUKTI]** `outputs/tables/cleaning_rule_counts.csv` dan `cleaning_report.json` (baris sebelum/sesudah, aturan yang paling banyak membuang).

**Serah terima ke B dan C:**
1. Catat angka **`Total baris silver`** dari `check_silver`.
2. Salin folder `data/processed/silver/fhvhv_clean` (seluruh isi) memakai disk eksternal, jaringan lokal, atau cloud (unggah sebagai folder/arsip). Windows: 7-Zip (format `.7z` atau `.zip`), Linux/macOS: `tar -cf silver.tar -C data/processed/silver fhvhv_clean`. Parquet sudah terkompresi, jadi arsip tidak mengecil banyak.
3. Kirim pesan serah terima:
```
SILVER SIAP. Total baris silver: <angka dari check_silver>. Commit config: <git rev-parse --short HEAD>.
Tempatkan di: data/processed/silver/fhvhv_clean/year=2026/month=*/...
Lalu jalankan: python scripts/check_silver.py (angka harus sama).
```
4. Commit hasil ingestion/cleaning (notebook 01 + `outputs/`): 
```
git add notebooks/01_ingest_parquet.ipynb outputs/ config/config.yaml
git status
git commit -m "feat(ingest): hasil ingestion dan cleaning data penuh"
git push -u origin feature/ingest-cleaning       # lalu PR -> review B/C -> merge
```
Segera merge PR ini supaya `cleaning_report.json` tersedia untuk pembanding B dan C.

### A8. Optimasi Spark pada data penuh
```
python scripts/run_optimization.py
python scripts/check_outputs.py --stage optimization
```
Jalankan **3 kali** (cache OS memengaruhi); salin `outputs/tables/optimization_summary.csv` setelah tiap run ke spreadsheet pribadi, lalu laporkan rata-rata dan nyatakan metodenya. Run terakhir yang tersimpan di `outputs/` yang di-commit.
**[BUKTI]** `optimization_summary.csv` + `outputs/metrics/explain_opt_*.txt` (bandingkan `SortMergeJoin` vs `BroadcastHashJoin`, `PartitionFilters` kosong vs berisi). **Jujur**: bila suatu teknik tidak mempercepat pada data Anda (mis. cache), laporkan apa adanya dan jelaskan alasannya.
Commit: `feat(optimization): hasil optimasi data penuh`, PR, merge.

### A9. Tulis laporan bagian 2, 3, 4, 5, 9 (di `report/laporan.md`)
- **Tulis di `report/laporan.md`** (templat), **bukan** di `laporan_generated.md`: ganti teks `**[TULIS: ...]**` dengan tulisan Anda; **biarkan** penanda `{{metric:...}}`, `{{table:...}}`, `{{figure:...}}` karena itu yang mengisi angka secara otomatis.
- Setiap klaim harus menyebut angka dari tabel/JSON. Jangan menulis angka dari ingatan.
- Slide milik A (2, 3, 4, 5, 6, 11-optimasi): kirim teks dan tangkapan layar ke B lewat file `report/slide_input_A.md` (commit biasa); B yang memasukkannya ke `slides.pptx`.

### A10. Perakit akhir laporan (Fase 4)
Setelah B dan C merge PR mereka dan `git pull`:
```
python scripts/check_outputs.py --stage all --no-models
python scripts/generate_report.py                 # -> report/laporan_generated.md; periksa daftar 'penanda belum terisi' (harus kosong)
cd report
pandoc laporan_generated.md -o laporan.docx       # jalankan dari folder report agar gambar ../outputs ditemukan
```
Buka `laporan.docx` di Word, rapikan, lalu **Save as PDF** -> `report/laporan.pdf` (menimpa templat). **[CEK]** jumlah halaman <= 15 di luar lampiran; tidak ada teks `[BELUM ADA` / `[TULIS` / `[ISI` tersisa (cari dengan Ctrl+F).
Hapus `laporan_generated.md` bila tidak ingin dikomit, atau komit sebagai sumber PDF. Commit `report/laporan.docx` (opsional) dan `report/laporan.pdf`.

**Checklist A:** [ ] repo + undangan  [ ] schema aktual diumumkan  [ ] ambang dikunci + alasannya  [ ] bronze dan silver penuh  [ ] angka silver diumumkan  [ ] notebook 01 beroutput data penuh  [ ] optimasi 3x  [ ] screenshot Spark UI  [ ] laporan 2-5, 9  [ ] laporan.pdf final.

---

## 4. FASE 2-3 - Anggota B (Ragil): Analytics & Streaming Lead

**Tujuan:** menjawab 5-7 pertanyaan bisnis dengan Spark (join, pivot/nested aggregation, Window, UDF, explain), serta demo streaming dengan >= 3 micro-batch.
**Output:** `02_batch_analytics.ipynb`, `03_streaming.ipynb` (beroutput data penuh), `outputs/*` untuk batch dan streaming, laporan 6-7, slide akhir.

### B1. Siapkan data kecil (selagi A memproses data penuh)
1. `git clone` repo; `git checkout -b feature/analytics-streaming`; ikuti Fase 0.5-0.7.
2. Taruh file `fhvhv_tripdata_2026-01.parquet` dari A di `data/raw/`; `python scripts/download_lookup.py`.
3. Buat silver **dev** milik Anda sendiri:
```
python scripts/run_pipeline.py --profile dev --to-stage cleaning
python scripts/check_silver.py --profile dev
```
**[CEK]** `HASIL: SILVER SIAP DIPAKAI` (bulan lain muncul sebagai PERINGATAN pada profil dev: normal).

### B2. Kembangkan notebook 02 pada data dev
1. Buka `notebooks/02_batch_analytics.ipynb`; ubah sel pertama menjadi `PROFILE = "dev"`.
2. Ubah dua sakelar:
   - `RUN_CLEANING = False` (silver dev sudah ada; sel akan membaca `cleaning_report.json`).
   - Ganti **isi sel kode** di bawah judul **"6. Optimasi Spark"** dengan sel ini (optimasi dijalankan A lewat skrip; notebook menampilkan hasilnya):
```python
RUN_OPTIMIZATION = False   # dijalankan Anggota A lewat scripts/run_optimization.py; hasil di-commit
summ = output_dir(cfg, "tables") / "optimization_summary.csv"
if summ.exists():
    display(pd.read_csv(summ))
else:
    print("Belum ada hasil optimasi pada profil ini. Pada data penuh: git pull setelah PR Anggota A di-merge.")
```
3. Jalankan semua sel. **[CEK]** tidak ada sel berstatus error; tabel Q1-Q7, SQL, UDF terisi; gambar Q1-Q8 tampil.
Q1-Q7 sudah memenuhi syarat tugas (join broadcast, pivot, Window x3, SQL, UDF vs Pandas UDF vs built-in, `explain`). Anda boleh menambah pertanyaan sendiri di sel baru.
**[RISIKO]** Python UDF sangat lambat pada data besar: itu temuan yang sah. `udf_benchmark_rows` (default 2 juta) membatasi ukuran uji; turunkan bila terlalu lama.

### B3. Kembangkan streaming pada data dev
```
python scripts/run_streaming.py --profile dev
```
Layar menampilkan `=== Micro-batch N ===` beserta 5 zona teratas. **[CEK]** `Micro-batch: >=3 (>=3: True)`; berkas `outputs_dev/tables/streaming_*.csv` terbentuk. Micro-batch kosong "hanya memajukan watermark" memang dilewati.
Bila hanya <3 micro-batch muncul: naikkan `streaming.num_files` di `config.yaml`.
Pelajari `docs/architecture.md` bagian streaming untuk menjelaskan **output mode, sink, checkpoint, watermark, dan alasan window 10 menit**: itu pertanyaan yang hampir pasti diajukan saat demo.

### B4. Tentukan hari streaming untuk data penuh (PR kecil)
Default `streaming.start_date: null` memakai **hari pertama** di data (1 Januari 2026, hari libur dengan pola tidak khas). Disarankan hari kerja biasa, mis. **`"2026-03-18"` (Rabu)**. Ubah di `config/config.yaml`, PR `chore(config): hari streaming`, beri tahu A dan C. Cantumkan alasannya di laporan.

### B5. Tunggu gerbang G3, lalu pasang silver penuh
1. Terima folder silver dari A; letakkan sebagai `data/processed/silver/fhvhv_clean/` (tidak boleh berlapis ganda: `.../fhvhv_clean/year=2026/...`).
2. `python scripts/download_lookup.py` bila lookup belum ada. `git checkout main && git pull` lalu `git checkout feature/analytics-streaming && git merge main` (ambil `cleaning_report.json` A).
3. `python scripts/check_silver.py` -> **`Total baris silver` harus sama dengan pesan A**. Bila berbeda, salinan tidak lengkap: ulangi penyalinan, **jangan lanjut**.

### B6. Eksekusi data penuh
1. Notebook 02: `PROFILE = None`; `RUN_CLEANING = False`; sel optimasi seperti B2; `RUN_FULL_BATCH = True`. Jalankan semua sel. Ulangi sel benchmark UDF 3 kali dan catat ketiga angka (rata-rata untuk laporan).
2. Notebook 03: `PROFILE = None`; jalankan semua sel. (Notebook ini memanggil `run_streaming` sendiri.)
3. Untuk **tangkapan layar demo**, jalankan sekali di terminal: `python scripts/run_streaming.py` dan foto 3 micro-batch berturut-turut.
4. Verifikasi:
```
python scripts/check_outputs.py --stage batch
python scripts/check_outputs.py --stage streaming
```
**[CEK]** keduanya `SEMUA LENGKAP`. **[BUKTI]** `outputs/tables/q1...q8*.csv`, `outputs/figures/q*.png`, `explain_q1_*`, `explain_q7_*`, `streaming_*.csv`, tangkapan layar micro-batch, tabel UDF.
**[RISIKO]** `OutOfMemoryError` pada Q7 (window zona-jam): turunkan `SPARK_CORES`, naikkan `SPARK_DRIVER_MEMORY`. Streaming terlalu sedikit data: periksa `start_date` memuat data.

### B7. Commit dan laporan
```
git add notebooks/02_batch_analytics.ipynb notebooks/03_streaming.ipynb outputs/ config/config.yaml
git status                          # tidak boleh ada data/model besar
git commit -m "feat(batch): hasil analytics dan streaming data penuh"
git push -u origin feature/analytics-streaming     # PR -> review A/C -> merge
```
Tulis laporan bagian 6-7 (`report/laporan.md`, aturan sama seperti A9). Setiap jawaban Q1-Q7 **wajib mengutip angka** dari tabel yang dihasilkan. Interpretasi zona/jam/provider ditulis dari output Anda sendiri.

### B8. Perakit akhir slide
Hanya B yang mengedit dan mengomit `report/slides.pptx` (file biner tidak bisa digabung Git).
1. Kumpulkan `report/slide_input_A.md` dan `slide_input_C.md` dari A dan C (teks, angka, tangkapan layar).
2. Buka `slides.pptx` di PowerPoint, ganti **seluruh** kotak oranye `[ISI]`/`[TEMPEL]` dengan konten nyata (warna oranye hilang saat diganti teks biasa).
3. Durasi: 12 menit presentasi + 5 menit demo. Catatan pembicara (Notes) sudah memuat alokasi waktu per slide.
4. Ekspor ke PDF -> `report/slides.pdf`. **[CEK]** tidak ada teks `[ISI` / `[TEMPEL` yang tersisa.

**Checklist B:** [ ] silver dev + notebook dev OK  [ ] hari streaming ditetapkan  [ ] silver penuh cocok  [ ] notebook 02 dan 03 beroutput data penuh  [ ] UDF 3x  [ ] 3 micro-batch terdokumentasi  [ ] check_outputs batch+streaming lengkap  [ ] laporan 6-7  [ ] slides.pptx + slides.pdf final.

---

## 5. FASE 2-3 - Anggota C (Dwi): ML & Orchestration Lead

**Tujuan:** model regresi dan K-Means yang valid (tanpa leakage), DAG Airflow yang berjalan, dokumentasi repo/AI yang jujur.
**Output:** `04_mllib.ipynb` (beroutput data penuh), `outputs/*` untuk ML dan clustering, bukti Airflow, laporan 8, 11, 12, README akhir, `docs/ai_usage.md`.

### C1. Siapkan data kecil
Sama dengan B1: clone repo, `git checkout -b feature/ml-orchestration`, ikuti Fase 0.5-0.7, taruh file Januari dari A di `data/raw/`, lalu:
```
python scripts/download_lookup.py
python scripts/run_pipeline.py --profile dev --to-stage cleaning
python scripts/check_silver.py --profile dev
```

### C2. Kembangkan ML pada data dev
```
python scripts/run_pipeline.py --profile dev --from-stage features --to-stage clustering
python scripts/check_outputs.py --profile dev --stage ml
python scripts/check_outputs.py --profile dev --stage clustering
```
**[CEK]** keduanya `LENGKAP`; di `outputs_dev/tables/ml_regression_comparison.csv` ada dua model; di `kmeans_k_selection.csv` ada beberapa nilai k.
Lalu buka `notebooks/04_mllib.ipynb`, set `PROFILE = "dev"`, jalankan semua sel; pastikan tidak ada error dan sel pemuatan model tersimpan (`PipelineModel.load`) bekerja.

**Pahami sebelum demo (pasti ditanya):**
- *Target leakage:* fitur hasil perjalanan (`driver_pay`, `tips`, `tolls`, durasi aktual, `fare_per_mile`) dilarang oleh `assert_no_leakage`; `trip_miles` diasumsikan jarak yang diketahui saat pemesanan (nyatakan asumsi ini di laporan).
- *Mengapa sampel:* pelatihan RF pada ratusan juta baris tidak realistis di 16 GB; `ml.target_rows` membatasi sampel acak, evaluasi pada test set terpisah.
- *Baseline:* RMSE memprediksi rata-rata; model harus dibandingkan terhadapnya.
- *Silhouette dan elbow:* `kmeans_k_selection.csv` memuat keduanya; `k` dipilih dari silhouette tertinggi kecuali di-override (`kmeans.k`).
- Label cluster di `label_heuristik` hanya otomatis: tulis interpretasi Anda sendiri.

### C3. Airflow (kerjakan selagi A memproses data penuh)

**Pilih jalur** (hasil Fase 0.3): Linux/macOS/WSL2 -> **Jalur 1**; tidak ada -> **Jalur 2**.

**Jalur 1 - Airflow tanpa Docker** (contoh di WSL2/Linux; macOS serupa). Project harus berada di filesystem Linux/WSL (`~/proyek/...`) dan memiliki `.venv` PySpark sendiri **di dalam WSL** (buat dengan perintah Fase 0.5 versi Linux; venv Windows tidak bisa dipakai di WSL). Juga taruh `fhvhv_tripdata_2026-01.parquet` dan lookup di `data/raw/` pada salinan WSL ini.
```bash
cd ~/proyek/nyc-mobility-intelligence
python3 -m venv .venv-airflow && source .venv-airflow/bin/activate     # venv TERPISAH dari .venv (PySpark)
export AIRFLOW_HOME="$(pwd)/airflow_home"
AIRFLOW_VERSION=2.9.3
PYTHON_VERSION="$(python -c 'import sys;print(f"{sys.version_info.major}.{sys.version_info.minor}")')"
pip install "apache-airflow==${AIRFLOW_VERSION}" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

# variabel yang dibaca DAG (WAJIB diexport SEBELUM menjalankan airflow)
export AIRFLOW__CORE__DAGS_FOLDER="$(pwd)/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export NYC_PROJECT_DIR="$(pwd)"
export NYC_PYTHON="$(pwd)/.venv/bin/python"         # Python yang memiliki PySpark
export NYC_PROFILE=dev                              # demo memakai data asli kecil
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
```
Verifikasi bertahap:
```bash
airflow db migrate
airflow dags list | grep nyc_mobility_intelligence                       # DAG terbaca tanpa error impor
airflow tasks test nyc_mobility_intelligence ingest 2026-01-01           # satu task nyata (profil dev: cepat)
airflow tasks test nyc_mobility_intelligence cleaning 2026-01-01
airflow tasks test nyc_mobility_intelligence batch_analytics 2026-01-01
airflow tasks test nyc_mobility_intelligence model_training 2026-01-01
```
**[CEK]** tiap perintah berakhir `Marking task as SUCCESS` (cara yang diuji penyusun di sandbox dengan data sintetis). Anda juga boleh mencoba satu run penuh: `airflow dags test nyc_mobility_intelligence` (penyusun belum sempat menuntaskan perintah ini di sandbox; bila Anda berhasil, itu bukti yang lebih baik).
Tampilan antarmuka (untuk tangkapan layar):
```bash
airflow standalone          # biarkan terbuka; catat password admin dari terminal atau $AIRFLOW_HOME/standalone_admin_password.txt
```
Buka `http://localhost:8080` (dari browser Windows juga bisa pada WSL2), login `admin`. Tunggu ±30 detik hingga DAG `nyc_mobility_intelligence` muncul, aktifkan (toggle), klik **Trigger DAG**.
**[BUKTI]** tangkapan layar tab **Graph** (urutan `ingest -> cleaning -> batch_analytics -> model_training`) dan **Grid/log** dengan semua task hijau.
**[RISIKO]** DAG tidak muncul -> `AIRFLOW__CORE__DAGS_FOLDER` salah atau variabel tidak diexport di terminal tempat `airflow standalone` berjalan. Task gagal `python: command not found`/`No module named pyspark` -> `NYC_PYTHON` salah. Task gagal `JAVA_HOME` -> export di terminal yang sama. Variabel harus diexport **sebelum** `airflow standalone` karena task mewarisi lingkungan scheduler.
**Keterbatasan yang wajib ditulis di laporan:** `standalone` memakai SQLite + SequentialExecutor (bukan produksi), `schedule=None` (manual), demonstrasi memakai profil `dev`.

**Jalur 2 - tidak ada Linux/macOS/WSL2 sama sekali**
1. Pinjam satu perangkat macOS/Linux/WSL2 (anggota lain, teman, laboratorium kampus) selama satu sesi, **hanya untuk Airflow**: cukup 1 file Januari dan profil `dev`; kemudian ikuti Jalur 1.
2. Bila benar-benar tidak ada: demonstrasi orkestrasi dengan `python scripts/run_pipeline.py --profile dev` (dependensi dan penghentian saat gagal sama dengan DAG), tunjukkan `dags/pipeline_dag.py` (kode DAG), dan **nyatakan terbuka di laporan dan presentasi** bahwa DAG tidak dieksekusi oleh Airflow di lingkungan kelompok, serta apa bedanya dengan Airflow (scheduler, UI, monitoring, retry). Penyusun juga belum menguji alternatif seperti Airflow pada layanan notebook cloud (mis. Colab); bila dicoba, perlakukan sebagai percobaan Anda sendiri.

### C4. Tunggu gerbang G3, pasang silver penuh
Langkah sama dengan B5: letakkan silver di `data/processed/silver/fhvhv_clean/`, `python scripts/check_silver.py`, **total baris harus sama** dengan pesan A, dan `git merge main` untuk mengambil `cleaning_report.json`.

### C5. Eksekusi ML penuh (notebook 04)
1. `PROFILE = None`; jalankan seluruh `04_mllib.ipynb` sekali. Notebook sudah memuat fitur -> regresi -> K-Means; **jangan** menjalankan `run_ml.py` terpisah (menggandakan pekerjaan berat).
2. Pantau Spark UI dan Task Manager. Catat waktu pelatihan tiap model (`train_sec` pada `ml_regression_comparison.csv`).
3. Verifikasi:
```
python scripts/check_outputs.py --stage ml
python scripts/check_outputs.py --stage clustering
```
**[CEK]** keduanya `SEMUA LENGKAP` (termasuk folder `models/`; folder ini **tidak** di-commit karena `.gitignore`; simpan untuk demo dan bila perlu bagikan lewat cloud).
**[BUKTI]** `ml_regression_comparison.csv` (RMSE/MAE/R2 + baseline di `ml_regression_report.json`), `ml_pred_vs_actual.png`, `kmeans_k_selection.csv`, `kmeans_cluster_profile.csv`, `kmeans_elbow_silhouette.png`, `kmeans_pca_clusters.png`, bukti `model.save` (sel pemuatan model di notebook).
**[RISIKO]** `OutOfMemoryError` saat RandomForest: ubah di `config.yaml` -> `ml.target_rows: 500000`, `ml.rf_max_depth: [8]`, `ml.rf_num_trees: [10]`, `SPARK_CORES=3`; **catat setiap perubahan dan alasannya di laporan** (bagian 8). Hasil tidak boleh dibandingkan antar-ukuran sampel tanpa menyebutnya. Untuk uji singkat saja, `ml.tuning: tvs` (default) lebih cepat daripada `cv`.

### C6. Commit dan laporan
```
git add notebooks/04_mllib.ipynb outputs/ config/config.yaml
git status
git commit -m "feat(ml): hasil regresi dan clustering data penuh"
git push -u origin feature/ml-orchestration         # PR -> review A/B -> merge
```
Tulis laporan bagian **8** (alasan target, anti-leakage, interpretasi RMSE/MAE/R2 terhadap baseline, keterbatasan sampel; makna bisnis tiap cluster dari tabel profil), **11** (pembagian tugas nyata + tautan commit/PR tiap anggota), **12** (kesimpulan dan keterbatasan). Kirim `report/slide_input_C.md` ke B.
**Konsolidasi bagian 10:** kumpulkan draf insight A dan B, pilih **3-5 insight** terbaik; tiap insight: temuan - bukti (tabel/gambar yang dirujuk) - rekomendasi - keterbatasan. Jangan menulis angka yang tidak ada di output.

### C7. Dokumen akhir repo
1. **`README.md` bagian 0:** ubah baris tingkat 4 menjadi hasil nyata: tanggal, mesin (spesifikasi ringkas), siapa yang menjalankan, ukuran data (baris/GB dari `ingestion_report.json`), dan durasi tiap tahap dari log; ubah status Airflow sesuai yang benar-benar Anda lakukan (Jalur 1 atau 2). **Hapus pernyataan "BELUM" hanya bila sudah benar-benar dijalankan.**
2. **`docs/ai_usage.md`:** isi semua **[ISI]**: model/versi AI, tanggal sesi, siapa memeriksa tiap bagian, hasil pengujian di mesin Anda, ketentuan dosen tentang AI. Jujur tentang bagian yang dibuat AI dan bagian yang Anda ubah.
3. Verifikasi reproduksi pada **clone bersih** (membuktikan repo lengkap dan dapat dijalankan orang lain):
```
cd <folder-lain>
git clone https://github.com/<akun-A>/nyc-mobility-intelligence.git verifikasi && cd verifikasi
python -m venv .venv && <aktifkan .venv> && pip install -r requirements.txt
python scripts/check_outputs.py --stage all --no-models
python -m pytest -q tests
python scripts/run_pipeline.py --profile sample --dry-run
```
**[CEK]** `SEMUA LENGKAP`, `15 passed`, rencana pipeline tercetak.

**Checklist C:** [ ] silver dev + ML dev OK  [ ] Airflow: Jalur 1 (task SUCCESS + screenshot Graph) atau Jalur 2 (transparan)  [ ] silver penuh cocok  [ ] notebook 04 beroutput data penuh  [ ] check_outputs ml+clustering lengkap  [ ] perubahan konfigurasi ML dicatat  [ ] laporan 8, 10, 11, 12  [ ] README bagian 0 diperbarui  [ ] ai_usage.md terisi  [ ] clone bersih lulus.

---

## 6. FASE 4 - Integrasi dan penyelesaian (gerbang G4 dan G5)

Urutan (tiap langkah menunggu langkah sebelumnya):
1. Semua PR (`feature/ingest-cleaning`, `feature/analytics-streaming`, `feature/ml-orchestration`) di-**merge** ke `main`. Semua anggota: `git checkout main && git pull`.
2. **A:** `python scripts/check_outputs.py --stage all --no-models` -> `SEMUA LENGKAP`. Bila ada yang hilang, pemilik tahap menjalankan ulang.
3. **A:** `python scripts/generate_report.py` -> daftar "penanda belum terisi" harus kosong -> konversi ke Word/PDF (A10).
4. **Konsistensi angka (semua, 30 menit):** buka `laporan_generated.md` dan periksa lima angka acak per bagian terhadap CSV/JSON sumbernya. Periksa bahwa interpretasi tidak bertentangan dengan tabel (mis. zona teratas yang disebut sama dengan Q1).
5. **B:** finalisasi `slides.pptx` dan `slides.pdf` (B8).
6. **C:** README + `ai_usage.md` + verifikasi clone bersih (C7).
7. **Tinjauan silang:** setiap anggota membaca bagian anggota lain, mencari klaim tanpa bukti atau angka yang tidak bisa dilacak.

### Pemetaan komponen wajib -> bukti

| Komponen wajib tugas | Pemilik | Bukti |
|---|---|---|
| SparkSession eksplisit, penjelasan memori driver/executor, `shuffle.partitions` | A | `01` sel konfigurasi, laporan 4 |
| Baca 6 file, `StructType`, schema/baris, validasi | A | `01`, `ingestion_report.json` |
| Parquet terpartisi `year/month`, tanpa small files | A | `bronze_stats` (jumlah dan rata-rata ukuran file) |
| Perbandingan ukuran dan waktu baca sebelum/sesudah | A | `benchmark`, `size_compare` |
| Spark UI dan DAG | A | tangkapan layar |
| Cleaning + jumlah baris sebelum/sesudah | A | `cleaning_report.json`, `cleaning_rule_counts.csv` |
| >= 1 join, pivot/nested aggregation, Window, UDF (+ perbandingan), SQL, `explain` | B | `02`, `q*.csv`, `explain_*.txt`, `udf_benchmark.csv` |
| >= 5 pertanyaan bisnis dijawab dengan hasil Spark | B | Q1-Q8 + interpretasi |
| >= 2 teknik optimasi + perbandingan waktu + `explain` | A | `optimization_summary.csv`, `explain_opt_*` |
| Streaming: file source, `readStream`, event time, window, watermark, stream-static join, checkpoint, >= 3 micro-batch | B | `03`, `streaming_batches.csv`, tangkapan layar |
| Fitur: StringIndexer, OneHotEncoder, VectorAssembler, Scaler/Bucketizer | C | `feature_engineering.py`, `04` |
| 2 model regresi, split, ParamGrid + TVS/CV, RMSE/R2, `model.save` | C | `ml_regression_comparison.csv`, folder `models/` |
| K-Means: scaling, k (elbow/silhouette), PCA, interpretasi | C | `kmeans_*`, `04` |
| Airflow DAG (dependensi benar, dapat dijelaskan) | C | `dags/pipeline_dag.py`, tangkapan layar Graph |
| 3-5 insight dengan bukti | Semua (konsolidasi C) | laporan 10 |
| Struktur repo, README, tanpa data besar | C | repo GitHub |
| Laporan <= 15 halaman, slide 12 menit, dokumen AI | A, B, C | `report/`, `docs/ai_usage.md` |
| Kontribusi terbukti lewat commit | Semua | riwayat commit/PR per branch |

---

## 7. FASE 5 - Gladi demo dan pengumpulan

### 7.1 Demo 5 menit (alokasi usulan)
| Menit | Anggota | Isi |
|---|---|---|
| 0:00-1:00 | A | Spark UI: DAG job, `PartitionFilters` pada plan, tabel optimasi |
| 1:00-3:00 | B | `python scripts/run_streaming.py`: tunjukkan 3 micro-batch berturut-turut dan jelaskan window/watermark/output mode |
| 3:00-4:00 | C | Hasil regresi vs baseline, profil cluster, muat model tersimpan |
| 4:00-5:00 | C | Graph Airflow (atau `run_pipeline.py --dry-run` bila Jalur 2) |

Persiapan: jalankan demo di **satu laptop** yang sudah berisi silver penuh dan model; jalankan semuanya **sekali sebelum presentasi**; siapkan **rekaman layar cadangan** tiap bagian (komputasi bisa lebih lambat dari rencana); buka Spark UI dan terminal lebih dulu. Bila streaming terlalu lama untuk 2 menit, pakai data/hari yang lebih kecil dan **nyatakan** hal itu.

### 7.2 Persiapan tanya-jawab
Setiap anggota harus bisa menjelaskan **seluruh pipeline** secara garis besar, dan bagiannya secara mendalam. Pertanyaan yang hampir pasti muncul: mengapa partisi `year/month`; apa beda local mode dan cluster; mengapa window 10 menit dan watermark 15 menit; apa beda output mode `update` dan `append`; bagaimana Anda mencegah target leakage; mengapa pelatihan memakai sampel; mengapa Python UDF lebih lambat; bagaimana Airflow dan skrip `run_pipeline.py` berbeda; apa keterbatasan hasil Anda.

### 7.3 Daftar periksa pengumpulan
- [ ] Repo GitHub: struktur sesuai tugas, tanpa data besar (`git ls-files | grep -i parquet` hanya menampilkan `data/sample/synthetic/*`)
- [ ] `report/laporan.pdf` final (<= 15 halaman di luar lampiran) dan `report/slides.pdf` final
- [ ] Tidak ada teks `[ISI`, `[TULIS`, `[TEMPEL`, `[BELUM ADA`, atau "TEMPLAT" yang tersisa di laporan dan slide
- [ ] Semua notebook beroutput **data penuh** (bukan dev/sample)
- [ ] README bagian 0 memuat status nyata; `docs/ai_usage.md` terisi
- [ ] Tautan repo dan akses dosen sudah benar
- [ ] Setiap anggota memiliki commit bermakna (cek tab Insights -> Contributors)

---

## 8. Lampiran

### 8.1 Perintah cepat

| Tujuan | Perintah |
|---|---|
| Aktifkan venv | Linux/macOS/WSL: `source .venv/bin/activate` - Windows CMD: `.venv\Scripts\activate.bat` - PowerShell: `.\.venv\Scripts\Activate.ps1` |
| Cek environment | `python scripts/env_check.py` |
| Uji sintetis penuh | `python scripts/run_pipeline.py --profile sample --with-streaming --with-optimization` |
| Uji data asli kecil | `python scripts/run_pipeline.py --profile dev` |
| Data penuh | `python scripts/run_pipeline.py --with-optimization` |
| Mulai dari tahap tertentu | `python scripts/run_pipeline.py --from-stage batch --to-stage clustering` |
| Lihat rencana tanpa menjalankan | `python scripts/run_pipeline.py --dry-run` |
| Cek serah terima silver | `python scripts/check_silver.py` |
| Cek kelengkapan hasil | `python scripts/check_outputs.py --stage <tahap\|all> [--no-models]` |
| Isi laporan dari hasil nyata | `python scripts/generate_report.py` |
| Unit test | `python -m pytest -q tests` |
| Notebook | `jupyter lab --notebook-dir=notebooks` |

### 8.2 Bila macet
Kirim ke grup (jangan hanya "error"): (1) OS dan jalur; (2) perintah yang dijalankan; (3) 20 baris terakhir keluaran (juga `logs/pipeline.log`); (4) hasil `python scripts/env_check.py`; (5) isi `.env` (tanpa data pribadi). Cek dulu `docs/troubleshooting.md`.

### 8.3 Prinsip kerja yang tidak boleh dilanggar
1. Tidak ada angka, grafik, atau insight yang tidak berasal dari hasil eksekusi data penuh Anda.
2. Hasil profil `sample` (sintetis) dan `dev` (sampel 5% satu bulan) **tidak boleh** masuk laporan sebagai temuan.
3. Tidak ada data di GitHub.
4. Ambang cleaning dan konfigurasi bersama berubah **hanya lewat PR dan pemberitahuan**; perubahan setelah G2 mengharuskan silver dibuat dan dibagikan ulang.
5. Bila suatu optimasi, model, atau teknik tidak memberi hasil baik, laporkan apa adanya.
