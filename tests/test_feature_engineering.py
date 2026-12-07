import pytest

from src.feature_engineering import (FORBIDDEN, assert_no_leakage, build_feature_frame, build_feature_stages,
                                     feature_columns, target_column)


def test_feature_columns_have_no_forbidden_for_both_targets(cfg):
    for target in ("base_passenger_fare", "duration_min"):
        cfg["ml"]["target"] = target
        assert not FORBIDDEN[target].intersection(feature_columns())
        assert_no_leakage(cfg)
    cfg["ml"]["target"] = "base_passenger_fare"


def test_leakage_guard_raises(cfg):
    cfg["ml"]["target"] = "base_passenger_fare"
    with pytest.raises(ValueError):
        assert_no_leakage(cfg, ["trip_miles", "driver_pay"])
    with pytest.raises(ValueError):
        assert_no_leakage(cfg, ["trip_miles", "duration_min"])


def test_unsupported_target_raises(cfg):
    cfg["ml"]["target"] = "tips"
    with pytest.raises(ValueError):
        target_column(cfg)
    cfg["ml"]["target"] = "base_passenger_fare"


def test_build_feature_frame_selects_and_casts(spark, cfg):
    cfg["ml"]["target"] = "duration_min"
    df = spark.createDataFrame(
        [(10, 20, "Uber", 8, 1, 3.0, True, 20.0, 15.0), (11, 21, "Lyft", None, 6, 2.0, False, 10.0, 9.0)],
        ["pu_loc", "do_loc", "provider", "pickup_hour", "pickup_dow", "trip_miles", "is_weekend", "duration_min", "fare"])
    out = build_feature_frame(df, cfg)
    assert out.count() == 1                                  # baris dengan null dibuang
    assert "fare" not in out.columns                         # tarif bukan fitur untuk target durasi
    assert dict(out.dtypes)["pu_loc"] == "string"
    cfg["ml"]["target"] = "base_passenger_fare"


def test_feature_stages_contain_required_transformers(cfg):
    stages, col = build_feature_stages(cfg)
    names = {type(s).__name__ for s in stages}
    assert {"StringIndexer", "OneHotEncoder", "VectorAssembler", "StandardScaler", "Bucketizer"} <= names
    assert col == "features"
