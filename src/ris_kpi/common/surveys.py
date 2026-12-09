"""One survey = one row of upc_to_run.csv = one silver folder Zone= / Phase= / Cycle= / UPC=. Every survey is run on its
own, with its own output folder and its own log folder:

    output  <GOLD_OUTPUT_DIR>/Zone=A/Phase=1/Cycle=1/UPC=N_01001_03002_RJ/<table>.csv
    logs    <LOG_DIR>/N_01001_03002_RJ_P1_C1_A/<command>_<YYYY-MM-DD_HHMMSS>.log, copied to
            <LOG_S3_URI>/N_01001_03002_RJ_P1_C1_A/ (common/run_log.py)

db_push/push_to_db.py builds the same two names (it does not import ris_kpi; tests/test_surveys.py checks they agree).

`ris-kpi run`, per survey (run_survey):
  1. every pipeline root (config.RisView / config.RisTrends) points at a new empty temporary folder and the silver
     scope is this survey only, so the survey is calculated from scratch (ris_view scenario 1: rows inserted 'Open',
     then the statuses from the DB tables)
  2. only when 1 succeeded: every file is copied to the survey's output folder (replacing the earlier run).
     A failed survey leaves its output folder as it was.
The files have no id / created_at / updated_at: db_push/push_to_db.py matches the DB rows on their business columns.
"""
import logging
import tempfile
from contextlib import contextmanager
from pathlib import Path

from ris_kpi import config
from ris_kpi.common import s3
from ris_kpi.common.io import join
from ris_kpi.common.silver import PARTITIONS, describe, run_scopes, scope_folders

log = logging.getLogger(__name__)


def list_surveys():
    """The run's surveys (config.SILVER_SCOPE / upc_to_run.csv), each with zone, phase, cycle and upc filled."""
    surveys = run_scopes()
    incomplete = [s for s in surveys if not all(s[key] for key in PARTITIONS)]
    if incomplete:
        raise ValueError("Every survey needs zone, phase, cycle and upc (one output folder and one log folder per "
                         "survey); incomplete: " + ", ".join(describe(s) for s in incomplete)
                         + ("" if config.CONSIDER_UPC_LIST else " — CONSIDER_UPC_LIST must be True (.env)"))
    return surveys


def output_dir(survey, root=None):
    """<GOLD_OUTPUT_DIR>/Zone=A/Phase=1/Cycle=1/UPC=N_01001_03002_RJ (same folder names as silver)."""
    return join(config.GOLD_OUTPUT_DIR if root is None else root, "/".join(scope_folders(survey)))


def log_folder(survey):
    """N/01001/03002/RJ, phase 1, cycle 1, zone A -> 'N_01001_03002_RJ_P1_C1_A'."""
    return f"{survey['UPC'].replace('/', '_')}_P{survey['Phase']}_C{survey['Cycle']}_{survey['Zone']}"


ROOTS = [(config.RisView, "SILVER_STATUS_ROOT"), (config.RisView, "INTERMEDIATE_ROOT"),
         (config.RisView, "KPI_OUTPUT_ROOT"), (config.RisTrends, "OUTPUT_ROOT")]


@contextmanager
def survey_context(survey, root):
    """Inside: the silver scope is this survey only and every pipeline table is read / saved in root."""
    saved = [(owner, name, getattr(owner, name)) for owner, name in ROOTS], config.SILVER_SCOPE
    for owner, name in ROOTS:
        setattr(owner, name, root)
    config.SILVER_SCOPE = [dict(survey)]
    try:
        yield root
    finally:
        for owner, name, value in saved[0]:
            setattr(owner, name, value)
        config.SILVER_SCOPE = saved[1]


def publish(folder, target):
    """Copy every <folder>/*.csv to <target>/<same name> (S3 or local), replacing the files there. Returns the names."""
    names = []
    for path in sorted(Path(folder).glob("*.csv")):
        destination = join(target, path.name)
        if s3.is_s3_uri(destination):
            s3.upload(path, destination)
        else:
            Path(destination).parent.mkdir(parents=True, exist_ok=True)
            Path(destination).write_bytes(path.read_bytes())
        log.info("Saved %s", destination)
        names.append(path.name)
    return names


def run_survey(survey, run_time):
    """Calculate one survey from scratch, then save it to its output folder (see the module doc).
    Raises when any part fails (nothing saved then). Returns the output folder."""
    from ris_kpi import pipelines

    target = output_dir(survey)
    with tempfile.TemporaryDirectory(prefix="ris_kpi_survey_") as tmp, survey_context(survey, tmp):
        results = pipelines.run_full(keep_going=True, run_time=run_time)
        failed = [name for name, (status, _, _) in results.items() if status != "OK"]
        if failed:
            raise RuntimeError(f"{', '.join(failed)} failed — nothing saved to {target}")
        log.info("%s save %s", "=" * 25, "=" * 25)
        names = publish(tmp, target)
    log.info("Survey %s saved to %s: %s", describe(survey), target, ", ".join(names))
    return target
