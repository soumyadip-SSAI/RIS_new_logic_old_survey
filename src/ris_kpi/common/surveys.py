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
  2. id / created_at of the survey's previous run, when its folder has one (carry_previous_ids), then sync-db-ids on
     the temporary files (id / created_at of the rows already in the DB, tools/db_ids_sync.py; the DB wins)
  3. only when 1 and 2 succeeded: every file is copied to the survey's output folder (replacing the earlier run).
     A failed survey leaves its output folder as it was.
`ris-kpi sync-db-ids` points the roots at the survey's output folder and syncs the files there in place.
"""
import logging
import tempfile
from contextlib import contextmanager
from pathlib import Path

from ris_kpi import config
from ris_kpi.common import s3, storage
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


def carry_previous_ids(folder, target):
    """id / created_at of the survey's previous run (<target>/ris_view_data.csv, ris_trends_data.csv) copied into the
    new files in folder, on the sync-db-ids keys. A pushed survey that is run again before the DB export has its rows
    keeps the ids it was pushed with, so the next push updates those rows instead of inserting them again
    (sync-db-ids runs after this and wins). No previous file: nothing to do."""
    from ris_kpi.tools.db_ids_sync import TABLES, copy_db_ids, log_report

    for name, cfg in TABLES.items():
        current = storage.find_latest(folder, cfg["run_name"])
        previous = storage.find_latest(target, cfg["run_name"])
        if current is None or previous is None:
            log.info("%s: no previous run saved in %s — new ids kept", name, target)
            continue
        run_data = storage.read_text(current, empty_as_null=False)
        try:
            out, report = copy_db_ids(run_data, storage.read_text(previous, empty_as_null=False), cfg["key"],
                                      f"{name} (previous run)")
        except KeyError as e:                       # a previous file without the key columns: not used
            log.warning("%s: previous run %s not used: %s", name, previous, e)
            continue
        log_report(f"{name} (previous run {previous})", report, ["upc_id", "survey_id", "defect_detected_on"])
        if report["changed"]:
            storage.write_csv(out, current)


def run_survey(survey, run_time):
    """Calculate one survey from scratch, sync the DB ids, then save it to its output folder (see the module doc).
    Raises when any part fails (nothing saved then). Returns the output folder."""
    from ris_kpi import pipelines
    from ris_kpi.tools.db_ids_sync import run_sync

    target = output_dir(survey)
    with tempfile.TemporaryDirectory(prefix="ris_kpi_survey_") as tmp, survey_context(survey, tmp):
        results = pipelines.run_full(keep_going=True, run_time=run_time)
        failed = [name for name, (status, _, _) in results.items() if status != "OK"]
        if failed:
            raise RuntimeError(f"{', '.join(failed)} failed — nothing saved to {target}")
        log.info("%s ids of the previous run %s", "=" * 25, "=" * 25)
        carry_previous_ids(tmp, target)
        log.info("%s sync-db-ids %s", "=" * 25, "=" * 25)
        if not run_sync():
            raise RuntimeError(f"sync-db-ids failed — nothing saved to {target}")
        log.info("%s save %s", "=" * 25, "=" * 25)
        names = publish(tmp, target)
    log.info("Survey %s saved to %s: %s", describe(survey), target, ", ".join(names))
    return target


def sync_survey(survey, dry_run=False, only=None):
    """sync-db-ids on the files in the survey's output folder (in place). Returns True when it succeeded."""
    from ris_kpi.tools.db_ids_sync import run_sync

    target = output_dir(survey)
    log.info("Survey folder: %s", target)
    with survey_context(survey, target):
        return run_sync(only=only, dry_run=dry_run)
