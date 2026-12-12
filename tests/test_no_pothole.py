"""Surveys listed in no_pothole_surveys.csv may have no master_pothole file: read as no rows, and their Pothole rows in
ris_view_data are written with total_defects_ca / affected_length_ca_m / _km = 0. Any other survey without the file
still stops with an error."""
import pandas as pd
import pytest

from ris_kpi import config
from ris_kpi.common.silver import load_silver, no_pothole_scopes
from ris_kpi.common.storage import as_text
from ris_kpi.ris_view.view_table import build_view

from test_new_logic import rows

UPC = pd.DataFrame({"upc": ["N/1"], "upc_length_km": [1.0], "upc_lane_length_km": [4.0]})
M10 = rows(lane=["L1"], start_chainage=[0.0], end_chainage=[10.0], length_m=[10.0], pavement_type=["Asphalt"],
           roughness_final_flag=[1], roughness_status=["Open"], rutting_final_flag=[0], rutting_status=["Open"],
           cracking_final_flag=[1], cracking_status=["Open"], final_flag=[1], total_status=["Open"])
LISTED = {"Zone": "E", "Phase": "1", "Cycle": "1", "UPC": "N/05048/02002/UP"}
OTHER = {"Zone": "E", "Phase": "1", "Cycle": "1", "UPC": "N/04040/02001/UP"}


def tables(pothole):
    return {
        "Roughness": rows(id=["a"], breach_flag=["1"], final_status=["Open"], pavement_type=["Asphalt"]),
        "Rutting": rows(id=["a"], breach_flag=["0"], final_status=["Open"], pavement_type=["Asphalt"]),
        "Cracking": rows(id=["a", "b"], breach_flag=["1", "1"], final_status=["Open", "Open"],
                         pavement_type=["Cement Concrete", "Asphalt"]),
        "Pothole": pothole,
        "Ravelling": rows(id=["a"], breach_flag=["0"], final_status=["Open"], pavement_type=["Asphalt"]),
    }


def no_pothole_file(tmp_path, monkeypatch, text="upc,phase,cycle,zone\nN_05048_02002_UP,1,1,E\n"):
    path = tmp_path / "no_pothole_surveys.csv"
    path.write_text(text)
    monkeypatch.setattr(config, "NO_POTHOLE_FILE", path)
    return path


def silver_table(root, scope, name):
    folder = root / f"Zone={scope['Zone']}" / f"Phase={scope['Phase']}" / f"Cycle={scope['Cycle']}" / \
        f"UPC={scope['UPC'].replace('/', '_')}"
    folder.mkdir(parents=True, exist_ok=True)
    pd.DataFrame({"id": ["x"], "upc": [scope["UPC"]], "breach_flag": ["1"]}).to_csv(folder / f"{name}.csv", index=False)


def test_pothole_without_silver_rows_is_written_as_zero():
    empty = rows(id=[], breach_flag=[], final_status=[], pavement_type=[])
    view = build_view(tables(empty), M10, UPC, zero_defects=["Pothole"])
    pothole = view[view.defect_type == "Pothole"]
    # one row per pavement group of the survey's Cracking rows, open and close
    assert sorted(zip(pothole.pavement_type, pothole.status)) == [
        ("Asphalt", "close"), ("Asphalt", "open"), ("Cement Concrete", "close"), ("Cement Concrete", "open")]
    assert (pothole[["total_defects_ca", "affected_length_ca_m", "affected_length_ca_km"]] == 0).all().all()
    total = view[(view.defect_type == "Total") & (view.status == "open")].iloc[0]
    assert total.total_defects_ca == 3                                  # roughness 1 + cracking 2
    text = as_text(view, empty_as_null=False)
    assert set(text.loc[text.defect_type == "Pothole", "total_defects_ca"]) == {"0"}       # not "0.0", not empty


def test_without_listing_no_pothole_rows_are_added():
    empty = rows(id=[], breach_flag=[], final_status=[], pavement_type=[])
    view = build_view(tables(empty), M10, UPC)
    assert "Pothole" not in set(view.defect_type)


def test_survey_with_potholes_is_unchanged():
    pothole = rows(id=["p"], breach_flag=["1"], final_status=["Closed"], pavement_type=["Asphalt"])
    view = build_view(tables(pothole), M10, UPC)
    pothole_rows = view[view.defect_type == "Pothole"]
    assert pothole_rows["total_defects_ca"].tolist() == [0, 1]           # Asphalt open 0, close 1


def test_listed_survey_without_pothole_file_reads_no_rows(tmp_path, monkeypatch):
    no_pothole_file(tmp_path, monkeypatch)
    monkeypatch.setattr(config, "SILVER_SCOPE", [LISTED])
    out = load_silver(tmp_path / "silver", config.POTHOLE_TABLE)
    assert out.empty and {"id", "upc", "breach_flag", "pavement_type"} <= set(out.columns)


def test_unlisted_survey_without_pothole_file_still_fails(tmp_path, monkeypatch):
    no_pothole_file(tmp_path, monkeypatch)
    monkeypatch.setattr(config, "SILVER_SCOPE", [OTHER])
    with pytest.raises(FileNotFoundError):
        load_silver(tmp_path / "silver", config.POTHOLE_TABLE)


def test_listed_survey_with_a_pothole_file_reads_it(tmp_path, monkeypatch):
    no_pothole_file(tmp_path, monkeypatch)
    monkeypatch.setattr(config, "SILVER_SCOPE", [LISTED])
    silver_table(tmp_path / "silver", LISTED, config.POTHOLE_TABLE)
    assert len(load_silver(tmp_path / "silver", config.POTHOLE_TABLE)) == 1


def test_other_tables_are_not_optional_for_listed_surveys(tmp_path, monkeypatch):
    no_pothole_file(tmp_path, monkeypatch)
    monkeypatch.setattr(config, "SILVER_SCOPE", [LISTED])
    with pytest.raises(FileNotFoundError):
        load_silver(tmp_path / "silver", config.CRACKING_TABLES["ca"])


def test_no_pothole_list(tmp_path, monkeypatch):
    assert no_pothole_scopes(tmp_path / "missing.csv") == []
    assert no_pothole_scopes(no_pothole_file(tmp_path, monkeypatch, "upc,phase,cycle,zone\n")) == []
    assert no_pothole_scopes(no_pothole_file(tmp_path, monkeypatch)) == [LISTED]
    with pytest.raises(ValueError):
        no_pothole_scopes(no_pothole_file(tmp_path, monkeypatch, "upc,phase,cycle,zone\nN/05048/02002/UP,1,,E\n"))


def test_repository_list():
    scopes = no_pothole_scopes(config.ROOT_DIR / "no_pothole_surveys.csv")
    # the list grows with every batch: it reads, and its first surveys are still there
    assert {"N/05048/02002/UP", "N/08035/01001/UP"} <= {s["UPC"] for s in scopes}
    assert all(all(s.values()) for s in scopes)
    assert config.RisView.ZERO_WHEN_NO_SILVER_ROWS == ["Pothole", "Cracking"]
