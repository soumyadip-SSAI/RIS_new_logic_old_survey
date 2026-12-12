"""Surveys listed in no_cracking_surveys.csv may have no cracking files (master_cracking_as_per_ca /
master_cracking_10m): read as no rows, no cracking flags in intermediate_10m_data, and their Cracking rows in
ris_view_data are written with 0. Any other survey without the files still stops with an error."""
import pandas as pd
import pytest

from ris_kpi import config
from ris_kpi.common.silver import EMPTY_TABLE_COLUMNS, load_silver, no_cracking_scopes
from ris_kpi.ris_view.intermediate_10m import build_intermediate_10m, ca_only, cracking_10m, line_defect_10m
from ris_kpi.ris_view.view_table import build_view

from test_new_logic import line_tables, rows
from test_no_pothole import M10, UPC

LISTED = {"Zone": "B", "Phase": "2", "Cycle": "1", "UPC": "N/09011/01001/RJ"}
OTHER = {"Zone": "B", "Phase": "2", "Cycle": "1", "UPC": "N/09011/01002/RJ"}
CRACKING = list(config.CRACKING_TABLES.values())


def no_cracking_file(tmp_path, monkeypatch, text="upc,phase,cycle,zone\nN_09011_01001_RJ,2,1,B\n"):
    path = tmp_path / "no_cracking_surveys.csv"
    path.write_text(text)
    monkeypatch.setattr(config, "NO_CRACKING_FILE", path)
    return path


def empty_silver(extra=()):
    return pd.DataFrame(columns=EMPTY_TABLE_COLUMNS + list(extra), dtype="string")


def tables(cracking, pothole):
    return {
        "Roughness": rows(id=["a"], breach_flag=["1"], final_status=["Open"], pavement_type=["Asphalt"]),
        "Rutting": rows(id=["a"], breach_flag=["0"], final_status=["Open"], pavement_type=["Asphalt"]),
        "Cracking": cracking,
        "Pothole": pothole,
        "Ravelling": rows(id=["a"], breach_flag=["1"], final_status=["Open"], pavement_type=["Asphalt"]),
    }


EMPTY = rows(id=[], breach_flag=[], final_status=[], pavement_type=[])


@pytest.mark.parametrize("table", CRACKING)
def test_listed_survey_without_cracking_files_reads_no_rows(tmp_path, monkeypatch, table):
    no_cracking_file(tmp_path, monkeypatch)
    monkeypatch.setattr(config, "SILVER_SCOPE", [LISTED])
    out = load_silver(tmp_path / "silver", table)
    assert out.empty and {"id", "upc", "lane", "breach_flag", "end_chainage"} <= set(out.columns)


@pytest.mark.parametrize("table", CRACKING)
def test_unlisted_survey_without_cracking_files_still_fails(tmp_path, monkeypatch, table):
    no_cracking_file(tmp_path, monkeypatch)
    monkeypatch.setattr(config, "SILVER_SCOPE", [OTHER])
    with pytest.raises(FileNotFoundError):
        load_silver(tmp_path / "silver", table)


def test_no_cracking_list_does_not_allow_a_missing_pothole(tmp_path, monkeypatch):
    no_cracking_file(tmp_path, monkeypatch)
    monkeypatch.setattr(config, "NO_POTHOLE_FILE", tmp_path / "missing.csv")
    monkeypatch.setattr(config, "SILVER_SCOPE", [LISTED])
    with pytest.raises(FileNotFoundError):
        load_silver(tmp_path / "silver", config.POTHOLE_TABLE)


def test_intermediate_without_cracking_rows():
    parent, ca, child = line_tables("1", ["1", "0"], "Open")
    rough = line_defect_10m(parent, ca, ca_only(child, "As per IRC", "r"), "roughness")
    rut = line_defect_10m(*line_tables("0", ["1", "1"], "Open"), "rutting")
    crack = cracking_10m(empty_silver(["final_status"]), ca_only(empty_silver(), "As per IRC", "c"))
    m = build_intermediate_10m(rough, rut, crack)
    assert len(m) == 4 and m["cracking_final_flag"].tolist() == [0] * 4
    assert m["roughness_final_flag"].tolist() == [1, 1, 0, 0] and m["final_flag"].tolist() == [1, 1, 0, 0]
    assert m["pavement_type"].tolist() == ["Asphalt"] * 4                 # from roughness when cracking has none


def test_cracking_zero_rows_take_the_pothole_pavement_groups():
    pothole = rows(id=["p", "q"], breach_flag=["1", "1"], final_status=["Open", "Open"],
                   pavement_type=["Asphalt", "Cement Concrete"])
    view = build_view(tables(EMPTY, pothole), M10.assign(cracking_final_flag=0), UPC, zero_defects=["Cracking"])
    crack = view[view.defect_type == "Cracking"]
    assert sorted(zip(crack.pavement_type, crack.status)) == [
        ("Asphalt", "close"), ("Asphalt", "open"), ("Cement Concrete", "close"), ("Cement Concrete", "open")]
    assert (crack[["total_defects_ca", "affected_length_ca_m", "affected_length_ca_km"]] == 0).all().all()
    total = view[(view.defect_type == "Total") & (view.status == "open")].iloc[0]
    assert total.total_defects_ca == 4                                  # roughness 1 + pothole 2 + ravelling 1


def test_no_cracking_and_no_pothole_rows_are_asphalt():
    view = build_view(tables(EMPTY, EMPTY), M10.assign(cracking_final_flag=0), UPC,
                      zero_defects=["Pothole", "Cracking"])
    for defect in ("Cracking", "Pothole"):
        part = view[view.defect_type == defect]
        assert sorted(zip(part.pavement_type, part.status)) == [("Asphalt", "close"), ("Asphalt", "open")]
        assert (part["total_defects_ca"] == 0).all()


def test_without_listing_no_cracking_rows_are_added():
    pothole = rows(id=["p"], breach_flag=["1"], final_status=["Open"], pavement_type=["Asphalt"])
    view = build_view(tables(EMPTY, pothole), M10.assign(cracking_final_flag=0), UPC)
    assert "Cracking" not in set(view.defect_type)


def test_no_cracking_list(tmp_path, monkeypatch):
    assert no_cracking_scopes(tmp_path / "missing.csv") == []
    assert no_cracking_scopes(no_cracking_file(tmp_path, monkeypatch)) == [LISTED]


def test_repository_list():
    scopes = no_cracking_scopes(config.ROOT_DIR / "no_cracking_surveys.csv")
    assert LISTED in scopes and all(all(s.values()) for s in scopes)
