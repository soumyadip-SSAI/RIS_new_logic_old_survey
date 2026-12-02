"""Saved tables (silver status, intermediate_10m_data, ris_view_data, ris_trends_data), on S3 or on the local disk
(a root is an S3 URI or a local path):

    <root>/<name>.csv        root = the folder of one survey (common/surveys.py), one file per table, overwritten

`ris-kpi run` points every root at an empty temporary folder per survey (common/surveys.py), so a step reads what
the step before it wrote in the same run; the finished files are then copied to the survey's output folder.
"""
import io
import logging
import tempfile
from pathlib import Path

import pandas as pd

from ris_kpi.common import s3
from ris_kpi.common.io import exists, join, local_file

log = logging.getLogger(__name__)


def table_location(root, name):
    """<root>/<name>.csv"""
    return join(root, f"{name}.csv")


def find_latest(root, name):
    """<root>/<name>.csv when it exists, else None."""
    location = table_location(root, name)
    return location if exists(location) else None


def require_latest(root, name):
    """find_latest, raising when there is no saved copy (a step reads the output of the step before it)."""
    location = find_latest(root, name)
    if location is None:
        raise FileNotFoundError(f"No saved {name}.csv in {root} — the step that writes it did not run")
    return location


def read_text(location, empty_as_null=True):
    """CSV with every column as text; empty_as_null=False keeps empty cells as '' (written back unchanged)."""
    with local_file(location) as path:
        return pd.read_csv(path, dtype=str, keep_default_na=empty_as_null, na_filter=empty_as_null,
                           encoding="utf-8-sig", low_memory=False)


def as_text(df, empty_as_null=True):
    """df as it reads back from its CSV (every column text), so it compares exactly with a saved table."""
    return read_text_buffer(df.to_csv(index=False), empty_as_null)


def read_text_buffer(text, empty_as_null=True):
    return pd.read_csv(io.StringIO(text), dtype=str, keep_default_na=empty_as_null, na_filter=empty_as_null,
                       low_memory=False)


def load_latest(root, name, empty_as_null=True):
    """(saved <name> as text, its location); (None, None) when there is none."""
    location = find_latest(root, name)
    if location is None:
        log.info("%s: no saved copy in %s", name, root)
        return None, None
    df = read_text(location, empty_as_null)
    log.info("%s: saved copy %s — %s rows", name, location, f"{len(df):,}")
    return df, location


def write_csv(df, location):
    """df as CSV at location (S3 URI or local path), replacing the file."""
    if s3.is_s3_uri(location):
        with tempfile.TemporaryDirectory(prefix="ris_kpi_") as tmp:
            path = Path(tmp) / Path(str(location)).name
            df.to_csv(path, index=False)
            s3.upload(path, location)
    else:
        Path(location).parent.mkdir(parents=True, exist_ok=True)
        df.to_csv(location, index=False)


def save_run(df, root, name):
    """<root>/<name>.csv (replaced). Returns the location."""
    out = table_location(root, name)
    write_csv(df, out)
    log.info("Saved %s — %s rows", out, f"{len(df):,}")
    return out
