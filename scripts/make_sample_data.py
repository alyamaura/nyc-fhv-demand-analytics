"""Membuat dataset SINTETIS berskema FHVHV untuk menguji MEKANIK pipeline (bukan untuk analisis).

PERINGATAN: data ini dibangkitkan secara acak. Seluruh hasil analisis/model dari profil
``sample`` TIDAK bermakna dan TIDAK boleh dimasukkan ke laporan sebagai temuan.

Output: data/sample/synthetic/fhvhv_tripdata_2026-01.parquet ... 2026-06.parquet
        data/sample/synthetic/taxi_zone_lookup.csv  (nama zona fiktif)
Jalankan:  python scripts/make_sample_data.py [--rows-per-month 12000]
"""
import argparse
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

BOROUGHS = ["Manhattan", "Brooklyn", "Queens", "Bronx", "Staten Island", "EWR"]
HOUR_W = np.array([2, 1.2, 0.8, 0.6, 0.7, 1.2, 2.2, 3.6, 4.2, 3.4, 3.0, 3.2,
                   3.4, 3.4, 3.6, 4.0, 4.6, 5.2, 5.4, 5.0, 4.4, 4.0, 3.6, 2.8])
DAYS = {1: 31, 2: 28, 3: 31, 4: 30, 5: 31, 6: 30}


def make_lookup(path: Path) -> pd.DataFrame:
    rng = np.random.default_rng(7)
    ids = np.arange(1, 266)
    bor = rng.choice(BOROUGHS[:5], size=len(ids), p=[0.28, 0.28, 0.27, 0.12, 0.05])
    lk = pd.DataFrame({"LocationID": ids, "Borough": bor,
                       "Zone": [f"SYNTH Zone {i:03d}" for i in ids],
                       "service_zone": np.where(bor == "Manhattan", "Yellow Zone", "Boro Zone")})
    lk.to_csv(path, index=False)
    return lk


def make_month(month: int, n: int, rng: np.random.Generator) -> pd.DataFrame:
    days = DAYS[month]
    day = rng.integers(1, days + 1, n)
    hour = rng.choice(24, n, p=HOUR_W / HOUR_W.sum())
    pu_w = 1.0 / np.arange(1, 266) ** 0.8
    pu = rng.choice(np.arange(1, 266), n, p=pu_w / pu_w.sum())
    do = rng.choice(np.arange(1, 266), n, p=pu_w / pu_w.sum())
    pick = (pd.to_datetime(f"2026-{month:02d}-01") + pd.to_timedelta(day - 1, unit="D")
            + pd.to_timedelta(hour, unit="h") + pd.to_timedelta(rng.integers(0, 3600, n), unit="s"))
    miles = np.round(np.clip(rng.lognormal(0.9, 0.8, n), 0.2, 40), 2)
    dur_min = np.clip(miles * rng.uniform(2.5, 5.5, n) + rng.uniform(3, 9, n), 3, 150)
    drop = pick + pd.to_timedelta(np.round(dur_min * 60), unit="s")
    peak = np.isin(hour, [7, 8, 9, 16, 17, 18, 19]).astype(float)
    fare = np.round(2.5 + 1.55 * miles + 0.35 * dur_min + 2.0 * peak + rng.normal(0, 1.2, n), 2).clip(3)
    lic = rng.choice(["HV0003", "HV0005"], n, p=[0.72, 0.28])
    df = pd.DataFrame({
        "hvfhs_license_num": lic, "dispatching_base_num": "B03404", "originating_base_num": "B03404",
        "request_datetime": pick - pd.to_timedelta(rng.integers(30, 400, n), unit="s"),
        "on_scene_datetime": pick - pd.to_timedelta(rng.integers(0, 120, n), unit="s"),
        "pickup_datetime": pick, "dropoff_datetime": drop, "PULocationID": pu, "DOLocationID": do,
        "trip_miles": miles, "trip_time": np.round(dur_min * 60).astype("int64"),
        "base_passenger_fare": fare, "tolls": np.where(rng.random(n) < 0.05, 6.94, 0.0),
        "bcf": np.round(fare * 0.0275, 2), "sales_tax": np.round(fare * 0.08875, 2),
        "congestion_surcharge": np.where(rng.random(n) < 0.4, 2.75, 0.0), "airport_fee": 0.0,
        "tips": np.where(rng.random(n) < 0.2, np.round(rng.uniform(1, 8, n), 2), 0.0),
        "driver_pay": np.round(fare * rng.uniform(0.62, 0.82, n), 2),
        "shared_request_flag": "N", "shared_match_flag": "N", "access_a_ride_flag": "N",
        "wav_request_flag": "N", "wav_match_flag": "N"})
    # --- data kotor sintetis (menguji aturan cleaning) ---
    k = max(2, int(0.004 * n))
    idx = rng.choice(n, 6 * k, replace=False)
    df.loc[idx[0:k], "dropoff_datetime"] = pd.NaT
    df.loc[idx[k:2 * k], "dropoff_datetime"] = df.loc[idx[k:2 * k], "pickup_datetime"] - pd.Timedelta(minutes=5)
    df.loc[idx[2 * k:3 * k], "trip_miles"] = 0.0
    df.loc[idx[3 * k:4 * k], "base_passenger_fare"] = -4.0
    df.loc[idx[4 * k:5 * k], "PULocationID"] = 999
    df.loc[idx[5 * k:6 * k], "pickup_datetime"] = pd.Timestamp("2025-12-31 23:00:00")
    dup = df.sample(k, random_state=month)
    return pd.concat([df, dup], ignore_index=True)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--rows-per-month", type=int, default=12000)
    ap.add_argument("--out", default=str(ROOT / "data" / "sample" / "synthetic"))
    args = ap.parse_args()
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    make_lookup(out / "taxi_zone_lookup.csv")
    rng = np.random.default_rng(42)
    for m in range(1, 7):
        df = make_month(m, args.rows_per_month, rng)
        table = pa.Table.from_pandas(df, preserve_index=False)
        if m == 6:  # uji drift: kolom baru + tipe integer berbeda
            df["cbd_congestion_fee"] = 0.75
            df["PULocationID"] = df["PULocationID"].astype("int32")
            df["trip_time"] = df["trip_time"].astype("int32")
            table = pa.Table.from_pandas(df, preserve_index=False)
        table = table.cast(pa.schema([
            f.with_type(pa.timestamp("us")) if pa.types.is_timestamp(f.type) else f for f in table.schema]))
        pq.write_table(table, out / f"fhvhv_tripdata_2026-{m:02d}.parquet", compression="snappy")
    print(f"Data sintetis dibuat di {out} (HANYA UNTUK UJI MEKANIK)")


if __name__ == "__main__":
    main()
