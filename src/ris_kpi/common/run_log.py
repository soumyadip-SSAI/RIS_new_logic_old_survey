"""One log folder per survey, one log file per run of that survey (common/surveys.log_folder):

    logs/N_01001_03002_RJ_P1_C1_A/run_2026-12-02_143005.log                  ris-kpi run
    logs/N_01001_03002_RJ_P1_C1_A/sync-db-ids_dry-run_2026-12-02_150210.log  ris-kpi sync-db-ids --dry-run
    logs/N_01001_03002_RJ_P1_C1_A/push_2026-12-02_151500.log                 db_push/push_to_db.py (written there)
    s3://dhms-new-stgae/DHMS/NSV/Gold/Processed_surveys/logs/<same folder>/<same name>

(config.LOG_DIR / config.LOG_S3_URI, from .env.) A run of several surveys writes one file per survey, each with only
that survey's lines. The file is copied to S3 when the survey ends, also when it failed; a failed copy is only a
warning (the run's result is not changed).
"""
import logging
from contextlib import contextmanager
from datetime import datetime

from ris_kpi import config
from ris_kpi.common import s3
from ris_kpi.common.logging import LOG_FORMAT

log = logging.getLogger(__name__)


def log_name(command, now=None):
    return f"{command}_{(now or datetime.now()):%Y-%m-%d_%H%M%S}.log"


def log_path(folder, command, now=None):
    """New log file path <LOG_DIR>/<folder>/<command>_<time>.log (folder created when missing)."""
    directory = config.LOG_DIR / folder
    directory.mkdir(parents=True, exist_ok=True)
    return directory / log_name(command, now)


def copy_to_s3(path, folder, uri=None):
    """Upload the log file to <LOG_S3_URI>/<folder>/<file name>; returns the S3 URI, or None (no LOG_S3_URI / upload
    failed)."""
    uri = (config.LOG_S3_URI if uri is None else uri).rstrip("/")
    if not uri:
        return None
    target = f"{uri}/{folder}/{path.name}"
    try:
        s3.upload(path, target)
    except Exception as e:                                   # never fail the run because of its log copy
        log.warning("Log not copied to %s: %s", target, e)
        return None
    return target


@contextmanager
def survey_log(folder, command, now=None):
    """Inside: every log line also goes into <LOG_DIR>/<folder>/<command>_<time>.log (yielded); the file is copied to
    S3 on the way out."""
    path = log_path(folder, command, now)
    handler = logging.FileHandler(path, encoding="utf-8")
    handler.setFormatter(logging.Formatter(LOG_FORMAT))
    root = logging.getLogger()
    root.addHandler(handler)
    try:
        yield path
    finally:
        root.removeHandler(handler)
        handler.close()
        copied = copy_to_s3(path, folder)
        if copied:
            log.info("Log copied to %s", copied)
