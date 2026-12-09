"""Old surveys without a survey_id (KEEP_ROWS_WITHOUT_SURVEY_ID): run keeps their rows with survey_id empty (pushed as
NULL; the push matches it with the DB's NULL, tests/test_push_match.py)."""
import pandas as pd

from ris_kpi import config
from ris_kpi.ris_trends import db_ids as trends_db_ids
from ris_kpi.ris_view import db_ids as view_db_ids


def _rows():
    return pd.DataFrame({"upc": ["N/1", "N/2", "N/3"], "phase": ["1"] * 3, "cycle": ["1"] * 3,
                         "defect_detected_on": ["2025-01-01"] * 3, "upc_id": ["u1", "u2", None],
                         "survey_id": ["s1", None, None], "survey_source_id": ["src"] * 3})


def test_run_keeps_rows_without_survey_id_only_with_the_setting(monkeypatch):
    for module in (view_db_ids, trends_db_ids):
        monkeypatch.setattr(config, "KEEP_ROWS_WITHOUT_SURVEY_ID", True)
        kept = module.drop_rows_without_ids(_rows())
        assert kept["upc"].tolist() == ["N/1", "N/2"]                 # N/3 has no upc_id -> still dropped
        assert kept["survey_id"].isna().tolist() == [False, True]     # stays empty (NULL in the DB)
        monkeypatch.setattr(config, "KEEP_ROWS_WITHOUT_SURVEY_ID", False)
        assert module.drop_rows_without_ids(_rows())["upc"].tolist() == ["N/1"]
