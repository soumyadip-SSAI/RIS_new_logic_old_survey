"""One log file per run in LOG_DIR, copied to LOG_S3_URI (gold CLI and db_push)."""
import importlib.util
import logging
from datetime import datetime
from pathlib import Path

import pytest

from ris_kpi import cli, config
from ris_kpi.common import run_log, s3

NOW = datetime(2026, 12, 2, 14, 30, 5)


def test_log_name():
    assert run_log.log_name("run", NOW) == "run_2026-12-02_143005.log"
    assert run_log.log_name("sync-db-ids_dry-run", NOW) == "sync-db-ids_dry-run_2026-12-02_143005.log"


def test_copy_to_s3(monkeypatch, tmp_path):
    uploads = []
    monkeypatch.setattr(s3, "upload", lambda path, uri: uploads.append((Path(path).name, uri)))
    f = tmp_path / "run_x.log"
    f.write_text("x")
    assert run_log.copy_to_s3(f, "s3://b/Gold/logs/") == "s3://b/Gold/logs/run_x.log"
    assert uploads == [("run_x.log", "s3://b/Gold/logs/run_x.log")]
    assert run_log.copy_to_s3(f, "") is None                           # empty = not copied


def test_failed_copy_is_only_a_warning(monkeypatch, tmp_path, caplog):
    def fail(path, uri):
        raise RuntimeError("AccessDenied")
    monkeypatch.setattr(s3, "upload", fail)
    f = tmp_path / "run_x.log"
    f.write_text("x")
    with caplog.at_level(logging.WARNING):
        assert run_log.copy_to_s3(f, "s3://b/logs") is None
    assert "not copied" in caplog.text


def test_cli_writes_the_log_file_and_copies_it(monkeypatch, tmp_path):
    monkeypatch.setattr(config, "LOG_DIR", tmp_path / "logs")
    monkeypatch.setattr(config, "LOG_S3_URI", "s3://b/Gold/logs")
    uploads = []
    monkeypatch.setattr(s3, "upload", lambda path, uri: uploads.append((Path(path).read_text(encoding="utf-8"), uri)))
    import ris_kpi.tools.db_ids_sync as sync
    monkeypatch.setattr(sync, "run_sync", lambda only, dry_run: logging.getLogger("x").info("synced") or True)
    with pytest.raises(SystemExit) as end:
        cli.main(["sync-db-ids", "--dry-run"])
    assert end.value.code == 0
    files = list((tmp_path / "logs").glob("sync-db-ids_dry-run_*.log"))
    assert len(files) == 1
    text = files[0].read_text(encoding="utf-8")
    assert "synced" in text and "sync-db-ids done" in text
    (copied, uri), = uploads
    assert uri == f"s3://b/Gold/logs/{files[0].name}"
    assert text.startswith(copied) and "sync-db-ids done" in copied      # the S3 copy has the whole run
    assert "Log copied to s3://b/Gold/logs/" in text[len(copied):]       # only the local file has this last line


def _push_module():
    path = Path(__file__).resolve().parents[1] / "db_push" / "push_to_db.py"
    spec = importlib.util.spec_from_file_location("push_to_db_test", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_push_log_file_and_copy(monkeypatch, tmp_path):
    pytest.importorskip("psycopg2")
    push = _push_module()
    monkeypatch.setattr(push, "load_env", lambda: None)
    monkeypatch.setenv("LOG_DIR", str(tmp_path / "logs"))
    monkeypatch.setenv("RIS_KPI_STORAGE", "s3")
    monkeypatch.setenv("LOG_S3_URI", "s3://b/Gold/logs/")
    path, uri = push.log_settings(True, NOW)
    assert path == tmp_path / "logs" / "push_dry-run_2026-12-02_143005.log" and uri == "s3://b/Gold/logs"
    assert push.log_settings(False, NOW)[0].name == "push_2026-12-02_143005.log"

    uploads = []

    class Client:
        def upload_file(self, path, bucket, key):
            uploads.append((Path(path).read_text(encoding="utf-8"), bucket, key))
    monkeypatch.setattr(push.boto3, "client", lambda name: Client())

    def failing_main(args):
        print("planning")
        raise RuntimeError("boom")
    monkeypatch.setattr(push, "main", failing_main)
    monkeypatch.setattr(push.sys, "argv", ["push_to_db.py"])
    assert push.run_logged() == 1
    (text, bucket, key), = uploads
    assert "planning" in text and "RuntimeError: boom" in text and "push FAILED" in text
    assert bucket == "b" and key.startswith("Gold/logs/push_dry-run_") and key.endswith(".log")
