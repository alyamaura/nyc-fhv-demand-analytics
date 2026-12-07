from datetime import datetime

from pyspark.sql import functions as F

from src.data_cleaning import add_derived_columns, apply_rules, standardize


def _df(spark):
    t = lambda s: datetime.strptime(s, "%Y-%m-%d %H:%M:%S")  # noqa: E731
    rows = [
        # provider, pickup, dropoff, pu, do, miles, fare, year
        ("HV0003", t("2026-01-05 08:00:00"), t("2026-01-05 08:20:00"), 10, 20, 3.0, 15.0, 2026),   # valid
        ("HV0005", t("2026-01-10 23:30:00"), t("2026-01-10 23:50:00"), 11, 21, 5.0, 25.0, 2026),   # valid (Sabtu)
        ("HV0003", t("2026-01-05 08:00:00"), t("2026-01-05 07:00:00"), 10, 20, 3.0, 15.0, 2026),   # dropoff < pickup
        ("HV0003", t("2026-01-05 08:00:00"), t("2026-01-05 08:20:00"), 10, 20, 0.0, 15.0, 2026),   # miles 0
        ("HV0003", t("2026-01-05 08:00:00"), t("2026-01-05 08:20:00"), 10, 20, 3.0, -2.0, 2026),   # fare negatif
        ("HV0003", t("2026-01-05 08:00:00"), t("2026-01-05 08:20:00"), 999, 20, 3.0, 15.0, 2026),  # zona invalid
        ("HV0003", t("2025-12-31 08:00:00"), t("2025-12-31 08:20:00"), 10, 20, 3.0, 15.0, 0),      # di luar periode
        ("HV0003", None, None, 10, 20, 3.0, 15.0, 2026),                                          # null waktu
    ]
    cols = ["provider_code", "pickup_ts", "dropoff_ts", "pu_loc", "do_loc", "trip_miles", "fare", "year"]
    return spark.createDataFrame(rows, cols)


def test_apply_rules_flags_only_valid_rows(spark, cfg):
    flagged, names = apply_rules(_df(spark), cfg, valid_ids=list(range(1, 266)))
    assert "invalid_location_id" in names
    assert flagged.filter("is_valid").count() == 2
    got = flagged.agg(*[F.sum(F.col(f"viol_{n}").cast("int")).alias(n) for n in names]).first().asDict()
    assert got["dropoff_not_after_pickup"] == 1
    assert got["distance_out_of_range"] == 1
    assert got["fare_out_of_range"] == 1
    assert got["invalid_location_id"] == 1
    assert got["pickup_outside_study_period"] == 1
    assert got["null_pickup_or_dropoff"] == 1


def test_apply_rules_without_lookup_skips_location_rule(spark, cfg):
    _, names = apply_rules(_df(spark), cfg, valid_ids=None)
    assert "invalid_location_id" not in names


def test_derived_columns(spark, cfg):
    good = _df(spark).limit(2).orderBy("pickup_ts")
    out = add_derived_columns(good, cfg).orderBy("pickup_ts").collect()
    assert out[0]["provider"] == "Uber" and out[1]["provider"] == "Lyft"
    assert out[0]["duration_min"] == 20.0
    assert out[0]["pickup_dow"] == 1 and out[0]["is_weekend"] is False     # 2026-01-05 = Senin
    assert out[1]["pickup_dow"] == 6 and out[1]["is_weekend"] is True      # 2026-01-10 = Sabtu
    assert out[0]["pickup_hour"] == 8


def test_standardize_renames_to_canonical(spark, cfg):
    raw = spark.createDataFrame(
        [("HV0003", datetime(2026, 1, 1, 1), datetime(2026, 1, 1, 2), 1, 2, 2.5, 9.0, 3600, 2026, 1)],
        ["hvfhs_license_num", "pickup_datetime", "dropoff_datetime", "PULocationID", "DOLocationID",
         "trip_miles", "base_passenger_fare", "trip_time", "year", "month"])
    out = standardize(raw, cfg)
    assert {"provider_code", "pickup_ts", "dropoff_ts", "pu_loc", "do_loc", "trip_miles", "fare",
            "trip_time_sec", "year", "month"} <= set(out.columns)
