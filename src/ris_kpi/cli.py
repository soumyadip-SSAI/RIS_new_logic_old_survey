"""Command line entry point: `ris-kpi <command>` (or `python -m ris_kpi <command>`).

    ris-kpi run                     # per survey: ris_view + ris_trends from scratch, sync-db-ids, save to its folder
    ris-kpi sync-db-ids --dry-run   # per survey: report the DB ids the saved files would take, nothing saved
    ris-kpi sync-db-ids             # per survey: copy the DB ids into the saved files again

Surveys (both commands), one at a time; a failed survey is logged and the next one still runs:
    default            the rows of upc_to_run.csv (UPC_LIST_FILE in .env): upc, phase, cycle, zone, all filled
    --upc-list FILE    the rows of another CSV
    --zone A --phase 1 --cycle 1 --upc N/01001/03002/RJ    one survey (all four)

Output: <S3_GOLD_OUTPUT_DIR>/Zone=A/Phase=1/Cycle=1/UPC=N_01001_03002_RJ/<table>.csv (common/surveys.py).
Logs: one file per survey and run, logs/N_01001_03002_RJ_P1_C1_A/<command>_<YYYY-MM-DD_HHMMSS>.log, copied to
<LOG_S3_URI>/N_01001_03002_RJ_P1_C1_A/ (common/run_log.py). Exit code 1 when any survey failed.
Then push the same surveys to the DB: python db_push/push_to_db.py (dry run), --dry-run false (db_push/README.md).
"""
import argparse
import logging
import sys
import time
from datetime import datetime

from ris_kpi.common.logging import setup_logging

log = logging.getLogger("ris_kpi")


SCOPE_ARGS = {"zone": "Zone", "phase": "Phase", "cycle": "Cycle", "upc": "UPC"}


def _scope_parser():
    """Options choosing the surveys (default: config.UPC_LIST_FILE)."""
    scope = argparse.ArgumentParser(add_help=False)
    group = scope.add_argument_group("surveys (default: the rows of upc_to_run.csv)")
    group.add_argument("--upc-list", metavar="CSV", help="surveys of this CSV (upc, phase, cycle, zone)")
    for arg, key in SCOPE_ARGS.items():
        group.add_argument(f"--{arg}", help=f"one survey: {key}= folder (give all four)")
    return scope


def apply_scope(args):
    """Scope options -> config.SILVER_SCOPE; returns (surveys, where they came from)."""
    from ris_kpi import config
    from ris_kpi.common.silver import make_scope, read_upc_list
    from ris_kpi.common.surveys import list_surveys
    one = {key: getattr(args, arg) for arg, key in SCOPE_ARGS.items() if getattr(args, arg, None) is not None}
    if one:
        config.SILVER_SCOPE, source = [make_scope(one)], "command line"
    elif getattr(args, "upc_list", None):
        config.SILVER_SCOPE, source = read_upc_list(args.upc_list), args.upc_list
    else:
        config.SILVER_SCOPE, source = None, str(config.UPC_LIST_FILE)
    return list_surveys(), source


def log_settings():
    from ris_kpi import config
    log.info("Settings: %s | RIS_KPI_STORAGE=%s | KEEP_ROWS_WITHOUT_UPC_ID=%s | KEEP_ROWS_WITHOUT_DEFECT_TYPE_ID=%s | "
             "KEEP_ROWS_WITHOUT_SURVEY_ID=%s | KEEP_ROWS_WITHOUT_SURVEY_SOURCE_ID=%s | survey_id from wfm_survey_schedule "
             "('Survey Final Approved')",
             config.ENV_FILE if config.ENV_FILE_FOUND else f"no {config.ENV_FILE} (defaults)", config.STORAGE,
             config.KEEP_ROWS_WITHOUT_UPC_ID, config.KEEP_ROWS_WITHOUT_DEFECT_TYPE_ID, config.KEEP_ROWS_WITHOUT_SURVEY_ID,
             config.KEEP_ROWS_WITHOUT_SURVEY_SOURCE_ID)
    if config.OLD_DROP_SETTING:
        log.warning("DROP_ROWS_WITHOUT_IDS=%s in .env is no longer read: use KEEP_ROWS_WITHOUT_UPC_ID / "
                    "_DEFECT_TYPE_ID / _SURVEY_ID / _SURVEY_SOURCE_ID", config.OLD_DROP_SETTING)
    if config.OLD_SURVEY_ID_FALLBACK:
        log.warning("SURVEY_ID_FALLBACK=%s in .env is no longer read: survey_id always comes from wfm_survey_schedule "
                    "(upc + survey_phase + survey_cycle, current_status 'Survey Final Approved')",
                    config.OLD_SURVEY_ID_FALLBACK)
    log.info("Paths: DB tables %s | silver %s | output %s", config.DB_TABLES_DIR, config.SILVER_INPUT_DIR,
             config.GOLD_OUTPUT_DIR)


def _build_parser():
    parser = argparse.ArgumentParser(prog="ris-kpi", description="RIS KPI of processed surveys, one survey at a time.")
    sub = parser.add_subparsers(dest="command", required=True)
    scope = [_scope_parser()]
    sub.add_parser("run", parents=scope, help="per survey: ris_view + ris_trends, sync-db-ids, save to its folder")
    sync = sub.add_parser("sync-db-ids", parents=scope,
                          help="per survey: copy id / created_at of ris_view_kpi / ris_trends_kpi (DB export) into "
                               "its saved ris_view_data / ris_trends_data")
    sync.add_argument("--dry-run", action="store_true", help="report only, nothing saved")
    sync.add_argument("--only", nargs="+", choices=["ris_view", "ris_trends"], help="these tables only")
    return parser


def run_one(args, survey, label, number, total):
    """One survey with its own log file; True when it succeeded."""
    from ris_kpi.common import run_log
    from ris_kpi.common.silver import describe
    from ris_kpi.common.surveys import log_folder, run_survey, sync_survey

    start = time.time()
    with run_log.survey_log(log_folder(survey), label) as path:
        log.info("Log file: %s", path)
        log.info("%s | survey %s of %s: %s", label, number, total, describe(survey))
        log_settings()
        try:
            if args.command == "run":
                run_survey(survey, run_time=datetime.now())
                ok = True
            else:
                ok = sync_survey(survey, dry_run=args.dry_run, only=args.only)
        except Exception:
            log.exception("%s FAILED for %s", label, describe(survey))
            ok = False
        log.info("%s %s for %s in %.1fs | log: %s", label, "done" if ok else "FAILED", describe(survey),
                 time.time() - start, path)
    return ok


def main(argv=None):
    args = _build_parser().parse_args(argv)
    setup_logging()
    label = args.command + ("_dry-run" if getattr(args, "dry_run", False) else "")
    try:
        surveys, source = apply_scope(args)
    except Exception:
        log.exception("%s: no survey list", label)
        sys.exit(1)
    from ris_kpi.common.silver import describe
    log.info("%s: %s survey(s) from %s", label, len(surveys), source)

    results = [(survey, run_one(args, survey, label, i, len(surveys))) for i, survey in enumerate(surveys, 1)]

    log.info("%s summary %s", "=" * 25, "=" * 25)
    for survey, ok in results:
        log.info("%-8s %s", "OK" if ok else "FAILED", describe(survey))
    logging.shutdown()
    sys.exit(0 if all(ok for _, ok in results) else 1)


if __name__ == "__main__":
    main()
