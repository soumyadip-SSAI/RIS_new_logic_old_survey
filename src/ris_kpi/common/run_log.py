"""One log file per run: <LOG_DIR>/<command>_<YYYY-MM-DD_HHMMSS>.log in the repository, copied to LOG_S3_URI when
the run ends (config.LOG_DIR / config.LOG_S3_URI, from .env).

    logs/run_2026-12-02_143005.log                 ris-kpi run
    logs/sync-db-ids_dry-run_2026-12-02_150210.log ris-kpi sync-db-ids --dry-run
    s3://dhms-new-stgae/DHMS/NSV/Gold/Processed_surveys/logs/<same name>

The copy is made also when the run fails; a failed copy is only a warning (the run's result is not changed).
"""
import logging
from datetime import datetime

from ris_kpi import config
from ris_kpi.common import s3

log = logging.getLogger(__name__)


def log_name(command, now=None):
    return f"{command}_{(now or datetime.now()):%Y-%m-%d_%H%M%S}.log"


def log_path(command, now=None):
    """New log file path for this run (LOG_DIR created when missing)."""
    config.LOG_DIR.mkdir(parents=True, exist_ok=True)
    return config.LOG_DIR / log_name(command, now)


def copy_to_s3(path, uri=None):
    """Upload the log file to <LOG_S3_URI>/<file name>; returns the S3 URI, or None (no LOG_S3_URI / upload failed)."""
    uri = (config.LOG_S3_URI if uri is None else uri).rstrip("/")
    if not uri:
        return None
    target = f"{uri}/{path.name}"
    try:
        s3.upload(path, target)
    except Exception as e:                                   # never fail the run because of its log copy
        log.warning("Log not copied to %s: %s", target, e)
        return None
    return target
