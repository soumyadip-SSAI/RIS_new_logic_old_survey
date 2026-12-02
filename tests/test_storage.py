"""Saved tables: <root>/<name>.csv on the local disk and on S3 (in-memory fake S3)."""
import pandas as pd
import pytest

from ris_kpi.common import storage

ROOT = "s3://bucket/Gold/Processed_surveys/Zone=A/Phase=1/Cycle=1/UPC=N_1"
DF = pd.DataFrame({"upc": ["N/1"], "phase": [1], "note": [None]})


def test_save_and_find_locally(tmp_path):
    assert storage.find_latest(tmp_path, "t") is None
    out = storage.save_run(DF, tmp_path, "t")
    assert out == tmp_path / "t.csv" and storage.find_latest(tmp_path, "t") == out
    storage.save_run(DF.assign(phase=2), tmp_path, "t")                        # replaced, same file
    assert storage.read_text(out)["phase"].tolist() == ["2"]
    assert [p.name for p in tmp_path.iterdir()] == ["t.csv"]
    with pytest.raises(FileNotFoundError, match="no_such"):
        storage.require_latest(tmp_path, "no_such")


def test_save_and_load_on_s3(fake_s3):
    assert storage.load_latest(ROOT, "t") == (None, None)
    assert storage.save_run(DF, ROOT, "t") == f"{ROOT}/t.csv"
    df, location = storage.load_latest(ROOT, "t")
    assert location == f"{ROOT}/t.csv" and df["upc"].tolist() == ["N/1"]
    assert list(fake_s3.objects) == ["bucket/Gold/Processed_surveys/Zone=A/Phase=1/Cycle=1/UPC=N_1/t.csv"]


def test_as_text_matches_saved_file(tmp_path):
    out = storage.save_run(DF, tmp_path, "t")
    pd.testing.assert_frame_equal(storage.as_text(DF), storage.read_text(out))
    assert storage.as_text(DF, empty_as_null=False)["note"].tolist() == [""]
