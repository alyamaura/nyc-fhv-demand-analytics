# Kamus Data

## A. Kolom mentah FHVHV (sesuai dokumentasi TLC; VERIFIKASI terhadap schema file Anda)

Pipeline tidak mengasumsikan kolom: `outputs/metrics/ingestion_report.json` dan `schema_raw_per_file.json` berisi schema aktual hasil inspeksi.

| Kolom | Arti |
|---|---|
| `hvfhs_license_num` | Kode lisensi perusahaan (HV0002 Juno, HV0003 Uber, HV0004 Via, HV0005 Lyft) |
| `dispatching_base_num`, `originating_base_num` | Basis TLC yang mengirim / memulai pesanan |
| `request_datetime`, `on_scene_datetime` | Waktu pesanan dibuat / pengemudi tiba di lokasi |
| `pickup_datetime`, `dropoff_datetime` | Waktu perjalanan dimulai / berakhir (jam dinding NYC) |
| `PULocationID`, `DOLocationID` | ID zona taksi pickup / dropoff (lihat Taxi Zone Lookup) |
| `trip_miles`, `trip_time` | Jarak (mil) dan durasi (detik) perjalanan |
| `base_passenger_fare` | Tarif dasar penumpang (sebelum tol, pajak, biaya lain, tip) |
| `tolls`, `bcf`, `sales_tax`, `congestion_surcharge`, `airport_fee`, `cbd_congestion_fee` | Komponen biaya tambahan (kolom terakhir hanya ada pada data yang lebih baru) |
| `tips`, `driver_pay` | Tip penumpang; total pendapatan pengemudi |
| `shared_request_flag`, `shared_match_flag`, `access_a_ride_flag`, `wav_request_flag`, `wav_match_flag` | Penanda Y/N: berbagi, Access-a-Ride, kendaraan ramah kursi roda |

## B. Taxi Zone Lookup
`LocationID`, `Borough`, `Zone`, `service_zone` (unduh: `python scripts/download_lookup.py`).

## C. Kolom SILVER (hasil cleaning)

| Kolom | Keterangan |
|---|---|
| `provider_code`, `provider` | Kode asli dan nama (Uber/Lyft/...; kode tak dikenal dipertahankan) |
| `pickup_ts`, `dropoff_ts` | Timestamp |
| `pu_loc`, `do_loc` | ID zona (int) |
| `trip_miles`, `fare` | Jarak (mil), `base_passenger_fare` (USD) |
| `trip_time_sec`, `driver_pay`, `tips`, `tolls` | Ada bila kolom tersedia (tips/tolls: NULL -> 0) |
| `duration_sec`, `duration_min` | Dihitung dari `dropoff_ts - pickup_ts` |
| `pickup_date`, `pickup_hour`, `pickup_dow` | Tanggal, jam (0-23), hari (1=Senin ... 7=Minggu) |
| `is_weekend` | `pickup_dow >= 6` |
| `fare_per_mile` | `fare / trip_miles` |
| `year`, `month` | Kolom partisi (dari `pickup_ts`) |

## D. Aturan cleaning (ambang di `config.yaml > cleaning`)
`null_pickup_or_dropoff`, `null_location`, `null_distance_or_fare`, `dropoff_not_after_pickup`, `duration_out_of_range` (60 dtk - 6 jam), `distance_out_of_range` (0,1 - 100 mil), `fare_out_of_range` (1 - 500 USD), `pickup_outside_study_period`, `invalid_location_id` (bukan ID pada lookup). Lalu `dropDuplicates` pada kunci `cleaning.dedup_keys`.
Ambang bersifat awal: sesuaikan setelah membaca `cleaning_report.json` dan catat alasannya di laporan.
