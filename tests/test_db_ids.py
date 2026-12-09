"""DB id columns of ris_view_data / ris_trends_data, and the UPC lengths from master_upc_project."""
import uuid

import pandas as pd

from ris_kpi.ris_trends import db_ids as trends_ids
from ris_kpi.ris_view import db_ids as view_ids
from ris_kpi.ris_view.project_master import load_project_master

DB = {
    "master_upc_project": pd.DataFrame({"id": ["11", "12"], "upc": ["N/1", "N_2"],
                                        "length_km": ["10.5", "x"], "lane_length_km": ["42", None]}),
    "master_survey_system": pd.DataFrame({"id": ["9"], "system_code": ["NSV"]}),
    "wfm_survey_schedule": pd.DataFrame({"id": ["s1", "s1", "x9"], "upc": ["N/1", "N/1", "N/1"],
                                         "survey_phase": ["1", "1", "1"], "survey_cycle": ["2.0", "2", "2"],
                                         "current_status": ["Survey Final Approved"] * 2 + ["Scheduled"]}),
    "master_defect_type": pd.DataFrame({
        "id": ["d-pot", "d-crack-rigid", "d-rut-flex"],
        "survey_system": ["NSV"] * 3,
        "asset_type": ["Flexible Pavement", "Rigid Pavements", "Flexible Pavement"],
        "defect_name": ["Pothole", "Crack on Rigid Pavement", "Rutting"]}),
}


def test_defect_type_keys():
    asset, name = view_ids.defect_type_keys(pd.Series(["Cracking", "Cracking", "Pothole", "Rutting", "Total"]),
                                            pd.Series(["Cement Concrete", "", None, "", ""]))
    assert asset.tolist()[:4] == ["Rigid Pavements", "Flexible Pavement", "Flexible Pavement", "Flexible Pavement"]
    assert name.tolist()[:4] == ["Crack on Rigid Pavement", "Cracking", "Pothole", "Rutting"]
    assert pd.isna(asset.iloc[4]) and pd.isna(name.iloc[4])


def view_rows(*rows):
    return pd.DataFrame([{"source_system": "NSV", "upc": u, "zone": "B", "phase": "1", "cycle": "2",
                          "defect_detected_on": "2026-01-05", "defect_type": d, "pavement_type": p, "status": "open",
                          "upc_length_km": 1.0, "upc_lane_length_km": 4.0, "total_defects_ca": 1,
                          "affected_length_ca_m": 10.0, "affected_length_ca_km": 0.01} for u, d, p in rows])


def test_view_ids_fallback_and_dropped_rows():
    out = view_ids.add_db_ids(view_rows(("N/1", "Pothole", None), ("N/1", "Cracking", "Cement Concrete"),
                                        ("N/1", "Rutting", None), ("N/1", "Total", None),
                                        ("N/2", "Pothole", None)), DB)
    out = view_ids.drop_rows_without_ids(out)                              # N/2: no wfm_survey_schedule row
    assert out["upc"].tolist() == ["N/1"] * 4
    assert out["upc_id"].unique().tolist() == ["11"] and out["survey_source_id"].unique().tolist() == ["9"]
    assert out["survey_id"].unique().tolist() == ["s1"]                    # same id on two rows: one survey
    assert out["defect_type_id"].tolist()[:3] == ["d-pot", "d-crack-rigid", "d-rut-flex"]
    assert pd.isna(out["defect_type_id"].iloc[3])                          # Total: no defect type id
    assert out["id"].is_unique and str(uuid.UUID(out["id"].iloc[0])) == out["id"].iloc[0]
    final = view_ids.finalize(out.assign(created_at="t", updated_at="t"))
    assert final.columns.tolist() == view_ids.FINAL_COLUMNS and "zone" not in final.columns


def test_trends_ids_and_dropped_rows():
    rows = pd.DataFrame({"upc": ["N/1", "N/2"], "phase": ["1", "1"], "cycle": ["2", "2"],
                         "source_system": ["NSV"] * 2, "defect_detected_on": ["2026-01-05"] * 2})
    out = trends_ids.drop_rows_without_ids(trends_ids.add_db_ids(rows, DB))
    assert out["upc"].tolist() == ["N/1"]                                  # N/2: no survey id -> dropped
    assert out[["upc_id", "survey_id", "survey_source_id"]].iloc[0].tolist() == ["11", "s1", "9"]
    assert "created_at" not in out.columns                                 # set when appended
    kept = trends_ids.drop_rows_without_ids(trends_ids.add_db_ids(rows, DB), keep={"survey_id": True})
    assert kept["upc"].tolist() == ["N/1", "N/2"] and pd.isna(kept["survey_id"].iloc[1])   # KEEP_ROWS_WITHOUT_SURVEY_ID


def test_view_rows_without_ids_kept_when_not_dropping():
    out = view_ids.add_db_ids(view_rows(("N/1", "Pothole", None), ("N/2", "Pothole", None)), DB)
    assert view_ids.drop_rows_without_ids(out)["upc"].tolist() == ["N/1"]
    kept = view_ids.drop_rows_without_ids(out, keep={"survey_id": True})
    assert kept["upc"].tolist() == ["N/1", "N/2"] and pd.isna(kept["survey_id"].iloc[1])


def test_keep_rows_settings_from_env(monkeypatch):
    from ris_kpi import config
    for value, expected in (("False", False), ("no", False), ("TRUE", True), ("", True)):
        monkeypatch.setenv("KEEP_ROWS_WITHOUT_SURVEY_SOURCE_ID", value)
        assert config.env_bool("KEEP_ROWS_WITHOUT_SURVEY_SOURCE_ID", True) is expected
    # the UPC filter follows KEEP_ROWS_WITHOUT_UPC_ID, the same for both tables
    assert config.RisView.FILTER_BY_PROJECT_MASTER is config.RisTrends.FILTER_BY_PROJECT_MASTER         is (not config.env_bool("KEEP_ROWS_WITHOUT_UPC_ID", False))


def test_one_setting_per_id(monkeypatch):
    from ris_kpi import config
    df = pd.DataFrame({"upc": ["a", "b", "c", "d", "e"], "phase": ["1"] * 5, "cycle": ["1"] * 5,
                       "defect_detected_on": ["2026-01-05"] * 5, "defect_type": ["Pothole"] * 4 + ["Total"],
                       "upc_id": [None, "u", "u", "u", "u"], "defect_type_id": ["d", None, "d", "d", None],
                       "survey_id": ["s", "s", None, "s", "s"], "survey_source_id": ["x", "x", "x", None, "x"]})
    assert view_ids.drop_rows_without_ids(df)["upc"].tolist() == ["b", "e"]       # defaults: only defect_type_id kept
    for col, setting in (("upc_id", "KEEP_ROWS_WITHOUT_UPC_ID"), ("survey_id", "KEEP_ROWS_WITHOUT_SURVEY_ID"),
                         ("survey_source_id", "KEEP_ROWS_WITHOUT_SURVEY_SOURCE_ID")):
        monkeypatch.setattr(config, setting, True)
    assert view_ids.drop_rows_without_ids(df)["upc"].tolist() == ["a", "b", "c", "d", "e"]
    monkeypatch.setattr(config, "KEEP_ROWS_WITHOUT_DEFECT_TYPE_ID", False)
    assert view_ids.drop_rows_without_ids(df)["upc"].tolist() == ["a", "c", "d", "e"]   # Total never dropped for it
    assert trends_ids.drop_rows_without_ids(df.drop(columns="defect_type_id"))["upc"].tolist() == list("abcde")


def test_upc_lengths_from_master_upc_project():
    info = load_project_master(DB["master_upc_project"]).set_index("upc")
    assert info.loc["N/1", "upc_length_km"] == 10.5 and info.loc["N/1", "upc_lane_length_km"] == 42
    assert pd.isna(info.loc["N/2", "upc_length_km"])                       # '_' form read as '/', invalid -> NaN


def wfm(*rows):
    """wfm_survey_schedule rows (id, upc, survey_phase, survey_cycle, current_status)."""
    return pd.DataFrame(rows, columns=["id", "upc", "survey_phase", "survey_cycle", "current_status"])


def test_survey_id_matched_on_upc_phase_cycle_only():
    """survey_id: upc + survey_phase + survey_cycle; survey_date (and defect_detected_on) are not part of the key."""
    db = dict(DB, wfm_survey_schedule=wfm(("s1", "N/1", "1", "2", "Survey Final Approved"),
                                          ("s1", "N_1", "1.0", "2", "Survey Final Approved"),
                                          ("s2", "N/2", "1", "2", "Survey Final Approved")))
    rows = pd.DataFrame({"upc": ["N_1", "N/1", "N/2", "N/1"], "phase": ["1", "1", "1", "1"],
                         "cycle": ["2", "2", "2", "3"], "source_system": ["NSV"] * 4,
                         "defect_detected_on": ["2026-01-05", "2026-03-09", None, "2026-01-05"]})
    out = trends_ids.add_db_ids(rows, db)
    assert out["survey_id"].tolist()[:3] == ["s1", "s1", "s2"]
    assert pd.isna(out["survey_id"].iloc[3])                               # cycle 3: no wfm_survey_schedule row
    view = view_ids.add_db_ids(view_rows(("N/1", "Pothole", None)).assign(defect_detected_on="2026-07-07"), db)
    assert view["survey_id"].tolist() == ["s1"]


# --- survey_id from wfm_survey_schedule: only 'Survey Final Approved' rows ------------------------------------------

WFM = wfm(("a1", "N/A", "1", "1", "Validation in Progress"),            # A: not approved -> no survey_id
          ("b1", "N/B", "1", "1", "Scheduled"),
          ("b2", "N_B", "1.0", "1", " survey final approved "),         # B: b2 (case / spaces / '_' / '1.0')
          ("c1", "N/C", "1", "1", "Survey Final Approved"),
          ("c2", "N/C", "1", "1", "Survey Final Approved"),            # C: two approved ids -> empty
          ("d1", "N/D", "2", "1", "Survey Final Approved"),            # D phase 2 / cycle 1 and cycle 2
          ("d2", "N/D", "2", "2", "Survey Final Approved"),
          (None, "N/E", "1", "1", "Survey Final Approved"),             # E: no id -> no survey_id
          ("f1", "N/F", "1", "1", "Survey Final Approved"),
          ("f1", "N/F", "1", "1", "Survey Final Approved"))             # F: repeated row, one id


def lookup(table=WFM):
    from ris_kpi.common.db_ids import survey_id_lookup
    out = survey_id_lookup(table)
    return {(u, p, c): sid for u, p, c, sid in zip(out["_upc"], out["_phase"], out["_cycle"], out["survey_id"])}


def test_survey_id_only_from_final_approved_rows():
    assert lookup() == {("N/B", "1", "1"): "b2", ("N/D", "2", "1"): "d1", ("N/D", "2", "2"): "d2",
                        ("N/F", "1", "1"): "f1"}


def test_survey_id_empty_wfm_table():
    assert lookup(wfm()) == {}


def test_survey_data_map_not_read():
    assert "survey_data_map" not in view_ids.id_db_tables() + trends_ids.id_db_tables()
    assert "wfm_survey_schedule" in view_ids.id_db_tables() and "wfm_survey_schedule" in trends_ids.id_db_tables()
    db = {k: v for k, v in DB.items() if k != "survey_data_map"}
    db["wfm_survey_schedule"] = WFM
    db["master_upc_project"] = pd.DataFrame({"id": ["u"], "upc": ["N/B"], "length_km": ["1"], "lane_length_km": ["4"]})
    rows = pd.DataFrame({"upc": ["N_B"], "phase": ["1.0"], "cycle": ["1"], "source_system": ["NSV"],
                         "defect_detected_on": ["2026-01-05"]})
    assert trends_ids.add_db_ids(rows, db)["survey_id"].tolist() == ["b2"]
    view = view_ids.add_db_ids(view_rows(("N/B", "Pothole", None)).assign(phase="1", cycle="1"), db)
    assert view["survey_id"].tolist() == ["b2"]


def test_survey_id_override_wins_and_adds_surveys_missing_from_the_db_copy(monkeypatch):
    # the WFM trigger's survey: N/B (lookup would give b2) -> override; N/NEW is not in wfm_survey_schedule at all
    monkeypatch.setenv("SURVEY_ID_OVERRIDE", "N_B|1.0|1=live-b ; N/NEW|2|1=live-new; broken")
    got = lookup()
    assert got[("N/B", "1", "1")] == "live-b" and got[("N/NEW", "2", "1")] == "live-new"
    db = dict(DB, wfm_survey_schedule=WFM,
              master_upc_project=pd.DataFrame({"id": ["u"], "upc": ["N/NEW"], "length_km": ["1"], "lane_length_km": ["4"]}))
    rows = pd.DataFrame({"upc": ["N_NEW"], "phase": ["2"], "cycle": ["1.0"], "source_system": ["NSV"],
                         "defect_detected_on": ["2026-01-05"]})
    assert trends_ids.add_db_ids(rows, db)["survey_id"].tolist() == ["live-new"]
    monkeypatch.delenv("SURVEY_ID_OVERRIDE")
    assert lookup()[("N/B", "1", "1")] == "b2"                             # unset: the lookup as before


def test_old_survey_id_fallback_setting_only_reported(monkeypatch):
    import subprocess, sys, os
    env = dict(os.environ, SURVEY_ID_FALLBACK="True")
    out = subprocess.run([sys.executable, "-c", "from ris_kpi import config as c; "
                          "print(c.OLD_SURVEY_ID_FALLBACK, hasattr(c, 'SURVEY_ID_FALLBACK'), "
                          "hasattr(c.RisView, 'SURVEY_ID_FALLBACK'))"],
                         env=env, capture_output=True, text=True, check=True).stdout.split()
    assert out == ["True", "False", "False"]


def test_old_names_used_as_fallback():
    db = dict(DB, master_defect_type=pd.DataFrame({
        "id": ["old-rough", "old-rut"], "survey_system": ["NSV"] * 2,
        "asset_type": ["Pavement (NSV)", "PAVEMENT"], "defect_name": ["Roughness", "Rutting"]}))
    out = view_ids.add_db_ids(view_rows(("N/1", "Roughness", None), ("N/1", "Rutting", None)), db)
    assert out["defect_type_id"].tolist() == ["old-rough", "old-rut"]


def test_refresh_replaces_stale_ids_on_saved_rows():
    db = dict(DB, master_defect_type=pd.DataFrame({
        "id": ["new-rough", "new-rav", "d-pot"], "survey_system": ["NSV"] * 3,
        "asset_type": ["Flexible Pavement"] * 3, "defect_name": ["Roughness", "Ravelling/ Stripping", "Pothole"]}))
    saved = pd.DataFrame({"survey_source_id": ["9", "9", "9", "9", "unknown"],
                          "defect_type": ["Roughness", "Ravelling", "Pothole", "Total", "Pothole"],
                          "pavement_type": ["", "", "", "", ""],
                          "defect_type_id": ["stale-1", "stale-2", "d-pot", None, "keep-me"],
                          "updated_at": ["t0"] * 5})
    out = view_ids.refresh_defect_type_ids(saved, db, touch=("updated_at", "t1"))
    assert out["defect_type_id"].tolist()[:3] == ["new-rough", "new-rav", "d-pot"]
    assert out["defect_type_id"].iloc[3] is None                         # Total: none
    assert out["defect_type_id"].iloc[4] == "keep-me"                    # unknown survey system: left as saved
    assert out["updated_at"].tolist() == ["t1", "t1", "t0", "t0", "t0"]  # touched only where the id changed
