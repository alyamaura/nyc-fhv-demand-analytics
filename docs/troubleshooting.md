# Troubleshooting

| Gejala | Penyebab | Solusi |
|---|---|---|
| `JAVA_HOME is not set` / `java: command not found` | Java belum terpasang | Pasang JDK 17 (mis. Temurin), set `JAVA_HOME`, buka terminal baru. Cek: `java -version` |
| `ModuleNotFoundError: No module named 'distutils'` | Python 3.12 + PySpark 3.5 | `pip install setuptools` (sudah ada di `requirements.txt`) |
| `UnsupportedOperationException: sun.misc.Unsafe or java.nio.DirectByteBuffer...` saat `toPandas`/Pandas UDF | Apache Arrow pada Java 21 (atau opsi JVM hilang) | Gunakan **JDK 17**. Opsi `-Dio.netty.tryReflectionSetAccessible=true` sudah diset di `build_spark`. |
| `OutOfMemoryError: Java heap space` | `driver_memory` kecil / shuffle besar | Naikkan `SPARK_DRIVER_MEMORY` di `.env` (maks ~60% RAM); tutup aplikasi lain; kurangi `SPARK_CORES`; jalankan `--profile dev` dulu |
| Perubahan `spark.driver.memory` tidak berpengaruh di Jupyter | JVM sudah berjalan | Restart kernel lalu buat session baru |
| `Parquet column cannot be converted ... INT32 / bigint` | Tipe kolom berbeda antar file | Sudah ditangani (`read_raw` meng-cast per file). Jangan membaca folder raw langsung dengan `spark.read.parquet(folder)` |
| `Tidak ada file Parquet cocok dengan 'fhvhv_tripdata_2026-*.parquet'` | Nama/lokasi file berbeda | Letakkan file di `data/raw/` atau ubah `paths.raw_dir` / `paths.raw_glob` di `config/config.yaml` |
| `KeyError: Kolom untuk peran ... tidak ditemukan` | Nama kolom pada data berbeda | Lihat `outputs/metrics/schema_raw_per_file.json`; tambahkan nama ke daftar `columns` di `config.yaml` |
| `Taxi Zone Lookup tidak ada` | File lookup belum diunduh | `python scripts/download_lookup.py` atau unduh manual dari halaman TLC ke `data/raw/taxi_zone_lookup.csv` |
| Windows: `winutils.exe` / `HADOOP_HOME` / error saat menulis Parquet atau checkpoint | Spark di Windows butuh binary Hadoop | Pasang `winutils.exe` + `hadoop.dll` (Hadoop 3.x), set `HADOOP_HOME`; atau jalankan di WSL2/Linux/macOS (disarankan untuk streaming) |
| Windows: `Python worker failed to connect back` | Worker memakai Python lain | Aktifkan `.venv` lalu jalankan; `build_spark` sudah memaksa `PYSPARK_PYTHON=sys.executable` |
| Spark UI tidak terbuka di `localhost:4040` | Port dipakai / aplikasi sudah selesai | Lihat URL yang dicetak notebook 01 (mis. 4041); UI hanya aktif selama session hidup |
| Streaming: tidak ada micro-batch | Folder input kosong / checkpoint lama | Biarkan `streaming.reset_checkpoint: true`; jalankan `python scripts/run_streaming.py` |
| Shuffle sangat lambat / disk penuh | Spill ke `/tmp` | Set `SPARK_LOCAL_DIR` ke disk dengan ruang >= 30 GB |
| Airflow: `ModuleNotFoundError: airflow` saat membuka `dags/pipeline_dag.py` | Airflow tidak terpasang di venv itu | Airflow dipasang di venv terpisah (lihat README). Alternatif: `python scripts/run_pipeline.py` |
| Airflow di Windows | Tidak didukung native | Gunakan WSL2/Linux/macOS, atau `run_pipeline.py` dan jelaskan keterbatasannya di laporan |
