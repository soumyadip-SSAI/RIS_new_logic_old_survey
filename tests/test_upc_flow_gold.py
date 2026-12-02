"""upc_flow support in gold: survey_id placeholder."""
import pandas as pd

from ris_kpi.common.db_ids import fill_survey_id_placeholders, survey_id_placeholder


def test_placeholder_is_stable_and_readable():
    a = survey_id_placeholder("N/01002/01001/GJ", "1", "2")
    assert a == survey_id_placeholder("N/01002/01001/GJ", "1", "2")          # same survey -> same text (overwrite)
    assert a.startswith("N_01002_01001_GJ_P1_C2_") and len(a.rsplit("_", 1)[1]) == 12
    assert a != survey_id_placeholder("N/01002/01001/GJ", "1", "1")


def test_fill_only_missing_and_only_when_enabled():
    df = pd.DataFrame({"_upc": ["N/1", "N/1"], "_phase": ["1", "2"], "_cycle": ["1", "1"], "survey_id": ["s1", None]})
    assert fill_survey_id_placeholders(df, False)["survey_id"].isna().sum() == 1
    out = fill_survey_id_placeholders(df, True)
    assert out["survey_id"].iloc[0] == "s1" and out["survey_id"].iloc[1] == survey_id_placeholder("N/1", "2", "1")

