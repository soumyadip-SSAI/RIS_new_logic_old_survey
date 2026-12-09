"""Rows without DB ids (KEEP_ROWS_WITHOUT_<ID>) and the defect_type_id refresh with an empty master_survey_system."""
from ris_kpi.config import RisView

from test_new_logic import rows


def test_statuses_still_from_the_db():
    """This copy keeps the DB status rule (udm_defect_reference + dlm_defect_case), not a fixed Open / Closed."""
    assert not getattr(RisView, "ALL_OPEN", False) and not getattr(RisView, "FIXED_STATUS", None)
    assert RisView.STATUS_DB_TABLES == ["dlm_defect_case", "udm_defect_reference"]


def test_rows_kept_without_survey_ids_but_not_without_upc_id():
    """master_survey_system / wfm_survey_schedule without a match (e.g. empty PROD export): the ris_view_data rows are
    still created with an empty survey_id / survey_source_id. upc_id stays required (UPC lengths): a UPC not in
    master_upc_project is filtered out, and a row without upc_id is dropped."""
    import pandas as pd

    from ris_kpi.common.db_tables import REQUIRED_COLUMNS
    from ris_kpi.ris_view.db_ids import add_db_ids, drop_rows_without_ids
    from ris_kpi.ris_view.project_master import filter_project_upcs, load_project_master
    from ris_kpi.ris_view.view_table import build_view

    keep = {"upc_id": False, "defect_type_id": True, "survey_id": True, "survey_source_id": True}   # the .env values
    db = {t: pd.DataFrame(columns=c, dtype="string") for t, c in REQUIRED_COLUMNS.items()}
    db["master_upc_project"] = pd.DataFrame({"id": ["u1"], "upc": ["N/1"], "length_km": ["2.5"],
                                             "lane_length_km": ["10"]}, dtype="string")
    project = load_project_master(db["master_upc_project"])
    table = lambda upc: rows(id=["a"], breach_flag=["1"], final_status=["Open"], pavement_type=["Asphalt"]).assign(upc=upc)
    tables = filter_project_upcs({d: pd.concat([table("N/1"), table("N/9")], ignore_index=True)
                                  for d in ("Roughness", "Rutting", "Cracking", "Pothole", "Ravelling")},
                                 project, not keep["upc_id"])
    assert all(set(df["upc"]) == {"N/1"} for df in tables.values())        # N/9 not in master_upc_project
    m10 = rows(lane=["L1"], start_chainage=[0.0], end_chainage=[10.0], length_m=[10.0], pavement_type=["Asphalt"],
               roughness_final_flag=[1], roughness_status=["Open"], rutting_final_flag=[0], rutting_status=[None],
               cracking_final_flag=[0], cracking_status=[None], final_flag=[1], total_status=["Open"])
    view = build_view(tables, m10, project)
    out = drop_rows_without_ids(add_db_ids(view, db), keep=keep)
    assert len(out) == len(view) > 0 and (out["upc_id"] == "u1").all()
    assert (out["upc_length_km"] == 2.5).all()
    assert out[["survey_id", "survey_source_id"]].isna().all().all()
    no_upc = drop_rows_without_ids(out.assign(upc_id=[pd.NA] + ["u1"] * (len(out) - 1)), keep=keep)
    assert len(no_upc) == len(out) - 1                                    # a row without upc_id is dropped


def test_defect_type_refresh_without_survey_source_id():
    """Rows kept without survey_source_id (empty master_survey_system in the DB export): the defect_type_id refresh
    does not fail and keeps the ids the rows already have."""
    import pandas as pd

    from ris_kpi.ris_view.db_ids import refresh_defect_type_ids

    df = pd.DataFrame({"defect_type": ["Pothole", "Total"], "pavement_type": [None, None],
                       "survey_source_id": [None, None], "defect_type_id": ["d-pot", None], "updated_at": ["t0", "t0"]})
    db = {"master_survey_system": pd.DataFrame(columns=["id", "system_code"], dtype="string"),
          "master_defect_type": pd.DataFrame({"id": ["d-pot"], "survey_system": ["NSV"],
                                              "asset_type": ["Flexible Pavement"], "defect_name": ["Pothole"]})}
    out = refresh_defect_type_ids(df, db, touch=("updated_at", "t1"))
    assert out["defect_type_id"].tolist()[0] == "d-pot" and pd.isna(out["defect_type_id"].iloc[1])
    assert out["updated_at"].tolist() == ["t0", "t0"]
