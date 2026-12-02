"""Old surveys without a survey_id (SURVEY_ID_PLACEHOLDER): run keeps their rows, sync-db-ids gives the dummy id."""
import pandas as pd

from ris_kpi import config
from ris_kpi.common.db_ids import survey_id_placeholder
from ris_kpi.ris_trends import db_ids as trends_db_ids
from ris_kpi.ris_view import db_ids as view_db_ids
from ris_kpi.tools import db_ids_sync as sync

KEY = sync.TABLES["ris_view"]["key"]


def test_dummy_ids_have_the_agreed_form():
    assert survey_id_placeholder("N/03008/04005/HR", "3", "1") == "N_03008_04005_HR_P3_C1_fd977d935d99"
    assert survey_id_placeholder("N/02001/19004/DL", "2", "2") == "N_02001_19004_DL_P2_C2_96c124929252"
    assert survey_id_placeholder("N/04032/02006/HR", "3", "1") == "N_04032_02006_HR_P3_C1_484b5e9f1a43"


def _rows():
    return pd.DataFrame({"upc": ["N/1", "N/2", "N/3"], "phase": ["1"] * 3, "cycle": ["1"] * 3,
                         "defect_detected_on": ["2025-01-01"] * 3, "upc_id": ["u1", "u2", None],
                         "survey_id": ["s1", None, None], "survey_source_id": ["src"] * 3})


def test_run_keeps_rows_without_survey_id_only_with_the_setting(monkeypatch):
    for module in (view_db_ids, trends_db_ids):
        monkeypatch.setattr(config, "SURVEY_ID_PLACEHOLDER", True)
        kept = module.drop_rows_without_ids(_rows(), drop=True)
        assert kept["upc"].tolist() == ["N/1", "N/2"]          # N/3 has no upc_id -> still dropped
        assert kept["survey_id"].isna().tolist() == [False, True]   # no dummy in the run: sync-db-ids gives it
        monkeypatch.setattr(config, "SURVEY_ID_PLACEHOLDER", False)
        assert module.drop_rows_without_ids(_rows(), drop=True)["upc"].tolist() == ["N/1"]


def view(survey_ids, ids, created):
    return pd.DataFrame({"id": ids, "upc": ["N/03008/04005/HR"] * len(ids), "phase": ["3.0"] * len(ids),
                         "cycle": ["1"] * len(ids), "survey_source_id": ["S"] * len(ids), "upc_id": ["U"] * len(ids),
                         "defect_detected_on": ["2025-01-25"] * len(ids), "survey_id": survey_ids,
                         "defect_type_id": ["crack", "crack"][:len(ids)], "status": ["open", "close"][:len(ids)],
                         "created_at": created})


def test_sync_gives_the_dummy_id_before_matching_the_db(monkeypatch):
    monkeypatch.setattr(config, "SURVEY_ID_PLACEHOLDER", True)
    dummy = "N_03008_04005_HR_P3_C1_fd977d935d99"
    run = view([None, ""], ["r1", "r2"], ["run", "run"])
    filled, n = sync.add_dummy_survey_ids(run, "t")
    assert n == 2 and filled["survey_id"].tolist() == [dummy, dummy]      # '3.0' read as phase 3

    # first push: not in the DB yet -> new rows keep their ids (INSERT)
    out, r = sync.copy_db_ids(filled, view([], [], []), KEY, "t")
    assert out["id"].tolist() == ["r1", "r2"] and r["not_in_db"] == 2
    # later run: the DB has the rows with the dummy id -> they take the DB ids (UPDATE, no second insert)
    db = view([dummy], ["d1"], ["2026-12-01"])
    out, r = sync.copy_db_ids(filled, db, KEY, "t")
    assert out["id"].tolist() == ["d1", "r2"] and out["created_at"].tolist() == ["2026-12-01", "run"]


def test_sync_without_the_setting_changes_nothing(monkeypatch):
    monkeypatch.setattr(config, "SURVEY_ID_PLACEHOLDER", False)
    run = view([None], ["r1"], ["run"])
    out, n = sync.add_dummy_survey_ids(run, "t")
    assert n == 0 and out["survey_id"].isna().all()


def test_sync_saves_the_file_when_only_dummy_ids_were_given(monkeypatch, tmp_path):
    monkeypatch.setattr(config, "SURVEY_ID_PLACEHOLDER", True)
    location = tmp_path / "ris_view_data.csv"
    view([None], ["r1"], ["run"]).to_csv(location, index=False)
    r = sync.sync_location("ris_view", location, view([], [], []), KEY, dry_run=False)
    assert r["dummy_survey_ids"] == 1 and r["changed"] == 0
    assert pd.read_csv(location, dtype=str)["survey_id"].tolist() == ["N_03008_04005_HR_P3_C1_fd977d935d99"]
