"""One survey at a time: folder names, survey list, run in an empty folder, save only when everything succeeded,
and the same names in db_push/push_to_db.py."""
import pandas as pd
import pytest

from ris_kpi import config, pipelines
from ris_kpi.common import storage, surveys
from ris_kpi.common.silver import make_scope, scope_folders
from ris_kpi.tools import db_ids_sync

from test_run_log import push_module, write_list

SURVEY = make_scope({"Zone": "A", "Phase": "1.0", "Cycle": "1", "UPC": "N_01001_03002_RJ"})


def test_names():
    assert surveys.output_dir(SURVEY, "s3://b/Gold/Processed_surveys/") == \
        "s3://b/Gold/Processed_surveys/Zone=A/Phase=1/Cycle=1/UPC=N_01001_03002_RJ"
    assert surveys.log_folder(SURVEY) == "N_01001_03002_RJ_P1_C1_A"


def test_list_surveys_needs_all_four_values(tmp_path):
    config.SILVER_SCOPE = [SURVEY, make_scope({"UPC": "N/2", "Phase": "1"})]
    with pytest.raises(ValueError, match="Zone=\\*/Phase=1/Cycle=\\*/UPC=N/2"):
        surveys.list_surveys()
    config.SILVER_SCOPE = [SURVEY]
    assert surveys.list_surveys() == [SURVEY]


def test_survey_context_sets_and_restores_the_roots(tmp_path):
    before = config.RisView.KPI_OUTPUT_ROOT, config.RisTrends.OUTPUT_ROOT, config.SILVER_SCOPE
    with surveys.survey_context(SURVEY, tmp_path):
        assert config.RisView.SILVER_STATUS_ROOT == config.RisView.INTERMEDIATE_ROOT == tmp_path
        assert config.RisView.KPI_OUTPUT_ROOT == config.RisTrends.OUTPUT_ROOT == tmp_path
        assert config.SILVER_SCOPE == [SURVEY]
        assert db_ids_sync.run_root(db_ids_sync.TABLES["ris_trends"]) == tmp_path
    assert (config.RisView.KPI_OUTPUT_ROOT, config.RisTrends.OUTPUT_ROOT, config.SILVER_SCOPE) == before


@pytest.fixture
def fake_pipeline(monkeypatch, tmp_path):
    """Steps that write into the survey's (temporary) roots; the output folder is tmp_path/gold."""
    monkeypatch.setattr(config, "GOLD_OUTPUT_DIR", tmp_path / "gold")
    state = {"fail": None, "sync_ok": True, "seen": []}

    def step(name):
        def run(run_time):
            state["seen"].append(storage.find_latest(config.RisView.KPI_OUTPUT_ROOT, "ris_view_data"))
            if state["fail"] == name:
                raise RuntimeError(f"{name} broke")
            storage.save_run(pd.DataFrame({"id": [name]}), config.RisView.KPI_OUTPUT_ROOT, f"{name}_data")
        return run
    monkeypatch.setattr(pipelines, "STEPS", {"ris_view": (step("ris_view"), []), "ris_trends": (step("ris_trends"), [])})
    monkeypatch.setattr(db_ids_sync, "run_sync", lambda only=None, dry_run=False: state["sync_ok"])
    return state


def test_run_survey_saves_every_file_to_the_survey_folder(fake_pipeline, tmp_path):
    target = surveys.run_survey(SURVEY, run_time=None)
    assert target == tmp_path / "gold/Zone=A/Phase=1/Cycle=1/UPC=N_01001_03002_RJ"
    assert sorted(p.name for p in target.iterdir()) == ["ris_trends_data.csv", "ris_view_data.csv"]
    assert fake_pipeline["seen"][0] is None and fake_pipeline["seen"][1] is not None   # trends sees view's file

    # a second run starts from an empty folder again (nothing read from the saved survey folder) and replaces it
    fake_pipeline["seen"].clear()
    surveys.run_survey(SURVEY, run_time=None)
    assert fake_pipeline["seen"][0] is None


@pytest.mark.parametrize("failure", ["step", "sync"])
def test_failed_survey_saves_nothing(fake_pipeline, tmp_path, failure):
    if failure == "step":
        fake_pipeline["fail"] = "ris_trends"
    else:
        fake_pipeline["sync_ok"] = False
    with pytest.raises(RuntimeError, match="nothing saved"):
        surveys.run_survey(SURVEY, run_time=None)
    assert not (tmp_path / "gold").exists()


def test_push_uses_the_same_names(tmp_path):
    pytest.importorskip("psycopg2")
    push = push_module()
    csv = write_list(tmp_path / "list.csv", [["N/01001/03002/RJ", "1.0", "1", "Zone=A"], ["N_01005_01009_HR", 2, 1, "B"],
                                             ["N/01001/03002/RJ", "1", "1", "A"]])            # duplicate dropped
    config.SILVER_SCOPE = None
    from ris_kpi.common.silver import read_upc_list
    ours = read_upc_list(csv)
    theirs = push.read_surveys(csv)
    assert theirs == ours and len(theirs) == 2
    for survey in ours:
        assert push.survey_folder(survey) == "/".join(scope_folders(survey))
        assert push.log_folder(survey) == surveys.log_folder(survey)
    write_list(tmp_path / "bad.csv", [["N/1", "", "1", "A"]])
    with pytest.raises(ValueError, match="every row needs"):
        push.read_surveys(tmp_path / "bad.csv")


def test_push_reads_and_stacks_every_survey(tmp_path, capsys):
    pytest.importorskip("psycopg2")
    push = push_module()
    one, two = (make_scope({"Zone": "A", "Phase": "1", "Cycle": "1", "UPC": u}) for u in ("N/1", "N/2"))
    for survey, ids in ((one, ["a"]), (two, ["b", "c"])):
        folder = tmp_path / push.survey_folder(survey)
        folder.mkdir(parents=True)
        pd.DataFrame({"id": ids, "x": "1"}).to_csv(folder / "ris_view_data.csv", index=False)
    cfg = push.TABLES["ris_view"]
    df, missing = push.read_surveys_table(cfg, [one, two], str(tmp_path))
    assert df["id"].tolist() == ["a", "b", "c"] and missing == []
    three = make_scope({"Zone": "A", "Phase": "1", "Cycle": "1", "UPC": "N/3"})
    df, missing = push.read_surveys_table(cfg, [one, three], str(tmp_path))
    assert df["id"].tolist() == ["a"] and len(missing) == 1 and "UPC=N_3" in missing[0]
    assert "!! N/3 phase 1 cycle 1 zone A: no" in capsys.readouterr().out


def test_rerun_keeps_the_ids_of_the_previous_run(tmp_path):
    """Run again before the DB export has the pushed rows: the new files take the previous run's ids on the
    sync-db-ids key; new rows keep their new id."""
    key = db_ids_sync.TABLES["ris_view"]["key"]

    def rows(ids, statuses, created):
        df = pd.DataFrame({c: "x" for c in key}, index=range(len(ids)))
        return df.assign(id=ids, status=statuses, created_at=created)
    new, previous = tmp_path / "new", tmp_path / "previous"
    storage.save_run(rows(["n1", "n2"], ["open", "close"], "2026-12-03"), new, "ris_view_data")
    storage.save_run(rows(["p1"], ["open"], "2026-12-01"), previous, "ris_view_data")
    surveys.carry_previous_ids(new, previous)
    out = storage.read_text(storage.table_location(new, "ris_view_data"))
    assert out["id"].tolist() == ["p1", "n2"] and out["created_at"].tolist() == ["2026-12-01", "2026-12-03"]
