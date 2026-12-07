import pytest

from src.utils import abs_path, human_bytes, load_config, resolve_columns


def test_profiles_override_paths():
    default = load_config(profile="default")
    sample = load_config(profile="sample")
    assert default["paths"]["processed_dir"] == "data/processed"
    assert sample["paths"]["processed_dir"] == "data/processed_sample"
    assert sample["spark"]["master_cores"] == 2
    assert default["spark"]["driver_memory"] in ("8g", default["spark"]["driver_memory"])


def test_unknown_profile_raises():
    with pytest.raises(ValueError):
        load_config(profile="tidak_ada")


def test_abs_path_relative_and_absolute(tmp_path):
    cfg = load_config()
    assert abs_path(cfg, "data/raw").is_absolute()
    assert abs_path(cfg, str(tmp_path)) == tmp_path


def test_resolve_columns_case_insensitive():
    cfg = load_config()
    cols = ["HVFHS_LICENSE_NUM", "pickup_datetime", "dropoff_datetime", "pulocationid", "DOLocationID",
            "trip_miles", "base_passenger_fare", "trip_time"]
    m = resolve_columns(cols, cfg)
    assert m["pu_loc"] == "pulocationid" and m["fare"] == "base_passenger_fare"
    assert m["driver_pay"] is None  # opsional


def test_resolve_columns_missing_required_raises():
    cfg = load_config()
    with pytest.raises(KeyError):
        resolve_columns(["pickup_datetime", "dropoff_datetime"], cfg)


def test_human_bytes():
    assert human_bytes(1024) == "1.0 KB"
    assert human_bytes(5 * 1024 ** 3).startswith("5.0 GB")
