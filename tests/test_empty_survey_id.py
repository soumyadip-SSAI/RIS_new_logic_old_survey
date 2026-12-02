"""Old surveys without a survey_id (KEEP_ROWS_WITHOUT_SURVEY_ID): run keeps their rows with survey_id empty (pushed as
NULL), sync-db-ids matches the empty survey_id with the DB's NULL."""
import pandas as pd

from ris_kpi import config
from ris_kpi.ris_trends import db_ids as trends_db_ids
from ris_kpi.ris_view import db_ids as view_db_ids
from ris_kpi.tools import db_ids_sync as sync

KEY = sync.TABLES["ris_view"]["key"]


def _rows():
    return pd.DataFrame({"upc": ["N/1", "N/2", "N/3"], "phase": ["1"] * 3, "cycle": ["1"] * 3,
                         "defect_detected_on": ["2025-01-01"] * 3, "upc_id": ["u1", "u2", None],
                         "survey_id": ["s1", None, None], "survey_source_id": ["src"] * 3})


def test_run_keeps_rows_without_survey_id_only_with_the_setting(monkeypatch):
    for module in (view_db_ids, trends_db_ids):
        monkeypatch.setattr(config, "KEEP_ROWS_WITHOUT_SURVEY_ID", True)
        kept = module.drop_rows_without_ids(_rows(), drop=True)
        assert kept["upc"].tolist() == ["N/1", "N/2"]                 # N/3 has no upc_id -> still dropped
        assert kept["survey_id"].isna().tolist() == [False, True]     # stays empty (NULL in the DB)
        monkeypatch.setattr(config, "KEEP_ROWS_WITHOUT_SURVEY_ID", False)
        assert module.drop_rows_without_ids(_rows(), drop=True)["upc"].tolist() == ["N/1"]


def view(survey_ids, ids, created, upc_ids=None):
    n = len(ids)
    return pd.DataFrame({"id": ids, "upc": ["N/03008/04005/HR"] * n, "survey_source_id": ["S"] * n,
                         "upc_id": upc_ids or ["U"] * n, "defect_detected_on": ["2025-01-25"] * n,
                         "survey_id": survey_ids, "defect_type_id": ["crack"] * n,
                         "status": ["open", "close", "open"][:n], "created_at": created})


def test_sync_keeps_survey_id_empty_and_matches_the_db_null():
    run = view([None, ""], ["r1", "r2"], ["run", "run"])

    # first push: not in the DB yet -> new rows keep their ids (INSERT), survey_id left empty
    out, r = sync.copy_db_ids(run, view([], [], []), KEY, "t")
    assert out["id"].tolist() == ["r1", "r2"] and r["not_in_db"] == 2
    assert out["survey_id"].fillna("").tolist() == ["", ""]

    # later run: the DB has the rows with survey_id NULL (empty in the export) -> they take the DB ids (UPDATE)
    db = view([None, None], ["d1", "d2"], ["2026-12-01", "2026-12-01"])
    out, r = sync.copy_db_ids(run, db, KEY, "t")
    assert out["id"].tolist() == ["d1", "d2"] and r["matched"] == 2
    assert out["survey_id"].fillna("").tolist() == ["", ""]


def test_empty_survey_id_does_not_match_another_survey():
    run = view([None], ["r1"], ["run"])
    db = view([None, "real-survey"], ["d-other-upc", "d-real"], ["x", "y"], upc_ids=["U2", "U"])
    out, r = sync.copy_db_ids(run, db, KEY, "t")
    assert out["id"].tolist() == ["r1"] and r["matched"] == 0      # other upc_id / a real survey_id: no match
