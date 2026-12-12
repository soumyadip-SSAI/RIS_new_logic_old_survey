"""Surveys listed in empty_pavement_surveys.csv keep their roughness / rutting rows with an empty pavement_type for
ris_trends (pavement_type stays empty). Rows of other surveys with an empty pavement_type are still dropped."""
import pandas as pd

from ris_kpi import config
from ris_kpi.common.silver import empty_pavement_scopes
from ris_kpi.ris_trends.categories import build_categories
from ris_kpi.ris_trends.kpi_metrics import build_kpis
from ris_kpi.ris_trends.loaders import load_parent
from ris_kpi.ris_trends.pipeline import combine

from test_new_logic import rows

LISTED = {"Zone": "B", "Phase": "1", "Cycle": "1", "UPC": "N/1"}
OTHER = {"Zone": "B", "Phase": "1", "Cycle": "1", "UPC": "N/2"}
KEEP = ["Asphalt", "Cement Concrete", "Hybrid"]


def silver(root, upc, pavement):
    folder = root / f"Zone=B/Phase=1/Cycle=1/UPC={upc.replace('/', '_')}"
    folder.mkdir(parents=True)
    pd.DataFrame({"id": ["a", "b"], "upc": [upc] * 2, "zone": ["B"] * 2, "phase": ["1"] * 2, "cycle": ["1"] * 2,
                  "detected_on": ["2026-01-05"] * 2, "threshold_name": ["As per CA"] * 2,
                  "pavement_type": pavement}).to_csv(folder / "master_roughness_parent.csv", index=False)


def listed_file(tmp_path, monkeypatch, text="upc,phase,cycle,zone\nN_1,1,1,B\n"):
    path = tmp_path / "empty_pavement_surveys.csv"
    path.write_text(text)
    monkeypatch.setattr(config, "EMPTY_PAVEMENT_FILE", path)
    return path


def test_listed_survey_keeps_empty_pavement_rows(tmp_path, monkeypatch):
    silver(tmp_path / "s", "N/1", ["", ""])
    silver(tmp_path / "s", "N/2", ["", "Asphalt"])
    monkeypatch.setattr(config, "SILVER_SCOPE", [LISTED, OTHER])
    listed_file(tmp_path, monkeypatch)
    out = load_parent(tmp_path / "s", "master_roughness_parent", [], KEEP)
    assert sorted(zip(out["upc"], out["pavement_type"].fillna("(empty)"))) == [
        ("N/1", "(empty)"), ("N/1", "(empty)"), ("N/2", "Asphalt")]


def test_without_list_empty_pavement_is_dropped(tmp_path, monkeypatch):
    silver(tmp_path / "s", "N/1", ["", "Asphalt"])
    monkeypatch.setattr(config, "SILVER_SCOPE", [LISTED])
    monkeypatch.setattr(config, "EMPTY_PAVEMENT_FILE", tmp_path / "missing.csv")
    assert empty_pavement_scopes() == []
    out = load_parent(tmp_path / "s", "master_roughness_parent", [], KEEP)
    assert out["pavement_type"].tolist() == ["Asphalt"]


def test_trends_rows_built_with_empty_pavement():
    parent = lambda mv: rows(threshold_name=["As per CA"] * 2, metric_value=mv, threshold_value=["2750.0"] * 2,
                             start_chainage=["0", "1000"], end_chainage=["1000", "1240"], pci=["80", "90"],
                             pavement_type=pd.array([pd.NA, pd.NA], dtype="string"))
    rough, rut = parent(["2000", "3000"]), parent(["1", "2"]).assign(threshold_value="10")
    out = combine(build_kpis(rough, rut, rough, "As per CA"), build_categories(rough, rut, "As per CA"))
    assert len(out) == 3 and out["pavement_type"].isna().all()
    assert out[["roughness_average_mm_km", "average_rutting_depth_mm", "pci_value"]].iloc[0].tolist() == [2500, 1.5, 85]
    assert out["roughness_ca_category"].tolist()[:2] == ["Good", "Poor"]
    assert out["lane_length_roughness_ca"].tolist()[:2] == [1000.0, 240.0]
