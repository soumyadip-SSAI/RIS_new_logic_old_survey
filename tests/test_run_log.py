"""One log folder per survey, one log file per run (gold CLI and db_push), copied to LOG_S3_URI/<folder>/."""
import importlib.util
import logging
from datetime import datetime
from pathlib import Path

import pandas as pd
import pytest

from ris_kpi import cli, config
from ris_kpi.common import run_log, s3, surveys

NOW = datetime(2026, 12, 2, 14, 30, 5)
FOLDER = "N_01001_03002_RJ_P1_C1_A"


def test_log_name_and_path(monkeypatch, tmp_path):
    assert run_log.log_name("run", NOW) == "run_2026-12-02_143005.log"
    monkeypatch.setattr(config, "LOG_DIR", tmp_path / "logs")
    assert run_log.log_path(FOLDER, "sync-db-ids_dry-run", NOW) == \
        tmp_path / "logs" / FOLDER / "sync-db-ids_dry-run_2026-12-02_143005.log"


def test_copy_to_s3(monkeypatch, tmp_path):
    uploads = []
    monkeypatch.setattr(s3, "upload", lambda path, uri: uploads.append((Path(path).name, uri)))
    f = tmp_path / "run_x.log"
    f.write_text("x")
    assert run_log.copy_to_s3(f, FOLDER, "s3://b/logs/") == f"s3://b/logs/{FOLDER}/run_x.log"
    assert uploads == [("run_x.log", f"s3://b/logs/{FOLDER}/run_x.log")]
    assert run_log.copy_to_s3(f, FOLDER, "") is None                   # empty = not copied


def test_failed_copy_is_only_a_warning(monkeypatch, tmp_path, caplog):
    def fail(path, uri):
        raise RuntimeError("AccessDenied")
    monkeypatch.setattr(s3, "upload", fail)
    f = tmp_path / "run_x.log"
    f.write_text("x")
    with caplog.at_level(logging.WARNING):
        assert run_log.copy_to_s3(f, FOLDER, "s3://b/logs") is None
    assert "not copied" in caplog.text


def write_list(path, rows):
    pd.DataFrame(rows, columns=["upc", "cycle", "phase", "zone"]).to_csv(path, index=False)
    return path


def test_cli_one_log_per_survey(monkeypatch, tmp_path):
    """Two surveys, the second fails: each has its own log file with only its lines, both copied; exit code 1."""
    monkeypatch.setattr(config, "LOG_DIR", tmp_path / "logs")
    monkeypatch.setattr(config, "LOG_S3_URI", "s3://b/logs")
    uploads = []
    monkeypatch.setattr(s3, "upload", lambda path, uri: uploads.append((Path(path).read_text(encoding="utf-8"), uri)))

    def fake_run(survey, run_time):
        logging.getLogger("x").info("calculated %s", survey["UPC"])
        if survey["UPC"].endswith("HR"):
            raise RuntimeError("boom")
    monkeypatch.setattr(surveys, "run_survey", fake_run)
    csv = write_list(tmp_path / "list.csv", [["N/01001/03002/RJ", "1", "1", "A"], ["N_01005_01009_HR", "2", "1", "B"]])

    with pytest.raises(SystemExit) as end:
        cli.main(["run", "--upc-list", str(csv)])
    assert end.value.code == 1
    ok_log, = (tmp_path / "logs" / FOLDER).glob("run_*.log")
    bad_log, = (tmp_path / "logs" / "N_01005_01009_HR_P1_C2_B").glob("run_*.log")
    ok_text, bad_text = ok_log.read_text(encoding="utf-8"), bad_log.read_text(encoding="utf-8")
    assert "calculated N/01001/03002/RJ" in ok_text and "N/01005/01009/HR" not in ok_text and "run done" in ok_text
    assert "RuntimeError: boom" in bad_text and "run FAILED" in bad_text and "N/01001/03002/RJ" not in bad_text
    assert [uri for _, uri in uploads] == [f"s3://b/logs/{FOLDER}/{ok_log.name}",
                                           f"s3://b/logs/N_01005_01009_HR_P1_C2_B/{bad_log.name}"]


def test_cli_sync_dry_run_log_name(monkeypatch, tmp_path):
    monkeypatch.setattr(config, "LOG_DIR", tmp_path / "logs")
    monkeypatch.setattr(config, "LOG_S3_URI", "")
    calls = []
    monkeypatch.setattr(surveys, "sync_survey", lambda survey, dry_run, only: calls.append(dry_run) or True)
    with pytest.raises(SystemExit) as end:
        cli.main(["sync-db-ids", "--dry-run", "--zone", "A", "--phase", "1", "--cycle", "1",
                  "--upc", "N/01001/03002/RJ"])
    assert end.value.code == 0 and calls == [True]
    assert len(list((tmp_path / "logs" / FOLDER).glob("sync-db-ids_dry-run_*.log"))) == 1


def test_cli_incomplete_survey_is_refused(monkeypatch, tmp_path):
    monkeypatch.setattr(config, "LOG_DIR", tmp_path / "logs")
    with pytest.raises(SystemExit) as end:
        cli.main(["run", "--upc", "N/01001/03002/RJ"])                          # no zone / phase / cycle
    assert end.value.code == 1 and not (tmp_path / "logs").exists()


def push_module():
    path = Path(__file__).resolve().parents[1] / "db_push" / "push_to_db.py"
    spec = importlib.util.spec_from_file_location("push_to_db_test", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_push_log_in_every_survey_folder(monkeypatch, tmp_path):
    pytest.importorskip("psycopg2")
    push = push_module()
    monkeypatch.setattr(push, "load_env", lambda: None)
    monkeypatch.setenv("LOG_DIR", str(tmp_path / "logs"))
    monkeypatch.setenv("RIS_KPI_STORAGE", "s3")
    monkeypatch.setenv("LOG_S3_URI", "s3://b/Gold/logs/")
    log_dir, name, uri = push.log_settings(True, NOW)
    assert (log_dir, name, uri) == (tmp_path / "logs", "push_dry-run_2026-12-02_143005.log", "s3://b/Gold/logs")
    assert push.log_settings(False, NOW)[1] == "push_2026-12-02_143005.log"

    uploads = []

    class Client:
        def upload_file(self, path, bucket, key):
            uploads.append((Path(path).read_text(encoding="utf-8"), bucket, key))
    monkeypatch.setattr(push.boto3, "client", lambda name: Client())

    def failing_main(args):
        print("planning")
        raise RuntimeError("boom")
    monkeypatch.setattr(push, "main", failing_main)
    csv = write_list(tmp_path / "list.csv", [["N/01001/03002/RJ", "1", "1", "A"], ["N/01005/01009/HR", "2", "1", "B"]])
    monkeypatch.setattr(push.sys, "argv", ["push_to_db.py", "--upc-list", str(csv)])
    assert push.run_logged() == 1
    files = sorted((tmp_path / "logs").glob("*/push_dry-run_*.log"))
    assert [f.parent.name for f in files] == [FOLDER, "N_01005_01009_HR_P1_C2_B"]
    assert files[0].read_text(encoding="utf-8") == files[1].read_text(encoding="utf-8")
    text = files[0].read_text(encoding="utf-8")
    assert "planning" in text and "RuntimeError: boom" in text and "push FAILED" in text
    assert [(b, k.rsplit("/", 1)[0]) for _, b, k in uploads] == [("b", f"Gold/logs/{FOLDER}"),
                                                               ("b", "Gold/logs/N_01005_01009_HR_P1_C2_B")]
    assert all(t == text for t, _, _ in uploads)
