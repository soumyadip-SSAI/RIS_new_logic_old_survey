"""All settings for the RIS KPI pipelines (new silver logic), in one place, grouped by pipeline step.

Run settings are read from the .env file in the repository root (committed; run settings only, no credentials).
An environment variable of the same name wins over the .env value; without .env the defaults below apply:
  RIS_KPI_STORAGE     s3 (default): inputs from S3, every output to S3 — the EC2 runs
                      (locations: S3_DB_TABLES_DIR, S3_SILVER_INPUT_DIR, S3_GOLD_OUTPUT_DIR)
                      local: input_data/ and output_data/ in the repository — development without AWS access
  CONSIDER_UPC_LIST   True (default): only the surveys of UPC_LIST_FILE; False: every silver folder
  UPC_LIST_FILE       the survey list, relative to the repository root (default upc_to_run.csv) or absolute
  KEEP_ROWS_WITHOUT_UPC_ID / _DEFECT_TYPE_ID / _SURVEY_ID / _SURVEY_SOURCE_ID
                      ris_view_data / ris_trends_data rows with that DB id empty: True = kept (id empty), False =
                      dropped; logged either way (common/id_rules.py). Defaults: only DEFECT_TYPE_ID True
  survey_id           always from wfm_survey_schedule: id of the row with the same upc + survey_phase + survey_cycle and
                      current_status 'Survey Final Approved' (common/db_ids.survey_id_lookup; survey_data_map not read)

AWS credentials are not set here: boto3 finds them itself (the EC2 instance role, or `aws configure` locally).
"""
import os
from pathlib import Path

# src/ris_kpi/config.py -> the project root (ris_kpi_golden_survey_processed), whose .env holds every setting
# (RIS_KPI_ROOT overrides it, e.g. for a non-editable install)
ROOT_DIR = Path(os.getenv("RIS_KPI_ROOT") or Path(__file__).resolve().parents[2])
ENV_FILE = ROOT_DIR / ".env"


def load_env(path=ENV_FILE):
    """KEY=VALUE lines of the .env file into os.environ (variables already set win; # comments, quotes allowed).
    Returns True when the file exists."""
    path = Path(path)
    if not path.is_file():
        return False
    for line in path.read_text(encoding="utf-8-sig").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        value = value.split(" #", 1)[0].strip().strip('"').strip("'")
        os.environ.setdefault(key.strip(), value)
    return True


def env_bool(name, default):
    """True / False setting from the environment (.env): true/false, yes/no, 1/0 (any case)."""
    value = (os.getenv(name) or "").strip().lower()
    if not value:
        return default
    if value in ("1", "true", "yes", "y"):
        return True
    if value in ("0", "false", "no", "n"):
        return False
    raise ValueError(f"{name} must be True or False (in {ENV_FILE} or the environment), not {value!r}")


ENV_FILE_FOUND = load_env()

STORAGE = (os.getenv("RIS_KPI_STORAGE") or "s3").strip().lower()



def env_s3(name, default):
    """S3 location from the environment (.env), else default; no trailing '/'."""
    return ((os.getenv(name) or "").strip() or default).rstrip("/")


if STORAGE == "s3":
    # Locations, set in .env (an empty or missing key = the default here):
    #   S3_DB_TABLES_DIR     input: DB tables written by the DB export job (dlm_defect_case, udm_defect_reference,
    #                        master_upc_project, master_survey_system, wfm_survey_schedule, master_defect_type) - <table>.csv
    #   S3_SILVER_INPUT_DIR  input: silver tables, one folder per survey (common/silver.py):
    #                        <dir>/Zone=B/Phase=1/Cycle=1/UPC=N_01002_01001_GJ/dlm_kpi_new/<table>.parquet
    #   S3_GOLD_OUTPUT_DIR   output: one folder per survey, like silver (common/surveys.py):
    #                        <dir>/Zone=A/Phase=1/Cycle=1/UPC=N_01001_03002_RJ/<table>.csv for every table (silver
    #                        status tables, intermediate_10m_data, ris_view_data, ris_trends_data), replaced by every
    #                        run of that survey
    DB_TABLES_DIR = env_s3("S3_DB_TABLES_DIR", "s3://dhms-new-stgae/NSV/DHMS/DIC_Staging/Latest")
    SILVER_INPUT_DIR = env_s3("S3_SILVER_INPUT_DIR", "s3://dhms-new-stgae/DHMS/NSV/Silver")
    GOLD_OUTPUT_DIR = env_s3("S3_GOLD_OUTPUT_DIR", "s3://dhms-new-stgae/DHMS/NSV/Gold/Processed_surveys")
elif STORAGE == "local":
    # Development without AWS access: fixed folders in the repository (same layout as on S3)
    INPUT_DATA_DIR = ROOT_DIR / "input_data"
    OUTPUT_DATA_DIR = ROOT_DIR / "output_data"
    DB_TABLES_DIR = INPUT_DATA_DIR / "raw_db_tables"   # <table>.csv, or <table>/<YYYY>/<MM>/<DD>/<table>.csv
    SILVER_INPUT_DIR = INPUT_DATA_DIR / "silver_data"
    GOLD_OUTPUT_DIR = OUTPUT_DATA_DIR / "Processed_surveys"
else:
    raise ValueError(f"RIS_KPI_STORAGE must be 's3' or 'local', not {STORAGE!r}")
# Where the pipeline steps read and write their tables (common/storage.py: <root>/<table>.csv). `ris-kpi run` points
# them at an empty temporary folder per survey and copies the result to the survey's folder in GOLD_OUTPUT_DIR
# (common/surveys.py).
SILVER_STATUS_ROOT = INTERMEDIATE_ROOT = KPI_OUTPUT_ROOT = GOLD_OUTPUT_DIR


# Which silver folders a run reads: <SILVER_INPUT_DIR>/Zone=<zone>/Phase=<phase>/Cycle=<cycle>/UPC=<upc>/...
# Set in .env (see the top of this file):
#   CONSIDER_UPC_LIST=True   the surveys listed in UPC_LIST_FILE (one row per survey folder). Must stay True here:
#                            every survey is run on its own and needs all four values (common/surveys.py)
# UPC_LIST_FILE: CSV with the columns upc, phase, cycle, zone (any order; upc in '/' or '_' form; every cell filled).
# Command line overrides (cli.py): --upc-list FILE, --zone/--phase/--cycle/--upc (one survey, all four given).
CONSIDER_UPC_LIST = env_bool("CONSIDER_UPC_LIST", True)
UPC_LIST_FILE = ROOT_DIR / (os.getenv("UPC_LIST_FILE") or "upc_to_run.csv").strip()   # an absolute path stays as is
# ris_view_data and ris_trends_data rows with an empty DB id, one setting per id (common/id_rules.py; set in .env):
# True = kept with the id empty (pushed as NULL), False = dropped; logged either way.
#   KEEP_ROWS_WITHOUT_UPC_ID            upc_id (master_upc_project). Also the UPC filter: False = UPCs not in
#                                       master_upc_project are left out (FILTER_BY_PROJECT_MASTER), True = kept with
#                                       empty upc_id and empty UPC lengths
#   KEEP_ROWS_WITHOUT_DEFECT_TYPE_ID    defect_type_id (master_defect_type; ris_view_data only, Total rows have none)
#   KEEP_ROWS_WITHOUT_SURVEY_ID         survey_id (wfm_survey_schedule, 'Survey Final Approved'); see below
#   KEEP_ROWS_WITHOUT_SURVEY_SOURCE_ID  survey_source_id (master_survey_system)
KEEP_ROWS_WITHOUT_UPC_ID = env_bool("KEEP_ROWS_WITHOUT_UPC_ID", False)
KEEP_ROWS_WITHOUT_DEFECT_TYPE_ID = env_bool("KEEP_ROWS_WITHOUT_DEFECT_TYPE_ID", True)
KEEP_ROWS_WITHOUT_SURVEY_SOURCE_ID = env_bool("KEEP_ROWS_WITHOUT_SURVEY_SOURCE_ID", False)
# DROP_ROWS_WITHOUT_IDS (the earlier single setting) is no longer read: a value still in .env is reported (cli.py)
OLD_DROP_SETTING = (os.getenv("DROP_ROWS_WITHOUT_IDS") or "").strip()
# survey_id (ris_view_data, ris_trends_data): wfm_survey_schedule.id of the row with the same upc + survey_phase +
# survey_cycle and current_status 'Survey Final Approved' (common/db_ids.survey_id_lookup). survey_data_map is not
# read. SURVEY_ID_FALLBACK (the earlier survey_data_map tie-break) is no longer read: a value in .env is reported (cli.py)
OLD_SURVEY_ID_FALLBACK = (os.getenv("SURVEY_ID_FALLBACK") or "").strip()
# Surveys without a 'Survey Final Approved' row in wfm_survey_schedule. Set in .env.
#   True  = `ris-kpi run` keeps their rows with an empty survey_id (upc_id / survey_source_id still required); the
#           push writes it as NULL (the DB column is a uuid with a foreign key to wfm_survey_schedule: no dummy id)
#           and matches an empty survey_id with the DB's NULL, so a later push updates those rows
#   False = rows without survey_id are dropped
KEEP_ROWS_WITHOUT_SURVEY_ID = env_bool("KEEP_ROWS_WITHOUT_SURVEY_ID", False)
# Set at run time from the settings above (list of {"Zone", "Phase", "Cycle", "UPC"}); None = not resolved yet
SILVER_SCOPE = None

# Run logs (common/run_log.py): one folder per survey, one file per run of that survey:
#   <LOG_DIR>/N_01001_03002_RJ_P1_C1_A/run_<YYYY-MM-DD_HHMMSS>.log   (LOG_DIR relative to the repository root, or
#   absolute), copied to <LOG_S3_URI>/N_01001_03002_RJ_P1_C1_A/ when the survey ends (S3 runs only; set but empty =
#   not copied). The DB push (db_push/push_to_db.py) writes push_<time>.log into the same folders.
LOG_DIR = ROOT_DIR / (os.getenv("LOG_DIR") or "logs").strip()
LOG_S3_URI = ((os.getenv("LOG_S3_URI", "s3://dhms-new-stgae/DHMS/NSV/Gold/Processed_surveys/logs") if STORAGE == "s3" else "")
              .strip().rstrip("/"))


# Silver tables (file names without extension; the same name in every UPC folder)
ROUGHNESS_TABLES = {"parent": "master_roughness_parent", "ca": "master_roughness_as_per_ca",
                    "child_10m": "master_roughness_child_10m"}
RUTTING_TABLES = {"parent": "master_rutting_parent", "ca": "master_rutting_as_per_ca",
                  "child_10m": "master_rutting_child_10m"}
CRACKING_TABLES = {"ca": "master_cracking_as_per_ca", "child_10m": "master_cracking_10m"}
POTHOLE_TABLE = "master_pothole"
RAVELLING_TABLE = "master_ravelling"
# Silver tables a run may lack completely: new-format surveys (deliverables D1-D4) have no ravelling, so with only
# such surveys in the run there is no master_ravelling file at all. Read as an empty table (logged), not an error.
OPTIONAL_SILVER_TABLES = [RAVELLING_TABLE]
# Surveys allowed to have no master_pothole file (columns upc, phase, cycle, zone; every cell filled; relative to the
# repository root or absolute; a missing / header-only file = none). For a listed survey without the file,
# master_pothole is read as no rows and its ris_view_data Pothole rows get total_defects_ca / affected_length_ca_m /
# _km = 0 (RisView.ZERO_WHEN_NO_SILVER_ROWS). Any other survey without the file still stops with an error.
NO_POTHOLE_FILE = ROOT_DIR / (os.getenv("NO_POTHOLE_FILE") or "no_pothole_surveys.csv").strip()
# Surveys allowed to have no cracking files (master_cracking_as_per_ca / master_cracking_10m; same columns / rules as
# NO_POTHOLE_FILE): read as no rows, their ris_view_data Cracking rows get 0 and intermediate_10m_data has no cracking
# flags. Any other survey without the files still stops with an error.
NO_CRACKING_FILE = ROOT_DIR / (os.getenv("NO_CRACKING_FILE") or "no_cracking_surveys.csv").strip()
# Surveys whose silver pavement_type is empty (same columns / rules as NO_POTHOLE_FILE): their roughness / rutting
# rows with an empty pavement_type are kept for ris_trends (pavement_type stays empty, NULL in the DB) instead of being
# dropped. Every other survey still needs a pavement_type in RisTrends.KEEP_PAVEMENT_TYPES.
EMPTY_PAVEMENT_FILE = ROOT_DIR / (os.getenv("EMPTY_PAVEMENT_FILE") or "empty_pavement_surveys.csv").strip()
# Rows used for the CA values ('As per CA'); 10m rows with this threshold_name only are dropped ('As per IRC')
CA_THRESHOLD_NAME = "As per CA"
IRC_ONLY_THRESHOLD = "As per IRC"
# Pavement type spellings unified when the silver tables are read
PAVEMENT_TYPE_ALIASES = {"Cement concrete": "Cement Concrete",
                         "Ashpalt": "Asphalt"}            # silver typo (N/02008/08002/MP P2C1)


class RisView:
    """RIS view (ris_kpi.ris_view): silver status -> intermediate_10m_data -> ris_view_data (+ DB ids).
    ris_view/pipeline.py picks the scenario from the surveys in the saved ris_view_data.csv:
    scenario 1 (some silver surveys are new): INSERT for the new surveys, then UPDATE for all;
    scenario 2 (no new survey): UPDATE for all (ris_view/incremental.py)."""
    # UPCs in '/' form (e.g. ["N/08009/04001/GJ"]). Empty = all UPCs.
    KEEP_UPCS = []

    # --- Input ---
    SILVER_INPUT_DIR = SILVER_INPUT_DIR
    # DB tables, read from DB_TABLES_DIR on every run (kept up to date there by the DB export job):
    # STATUS_DB_TABLES (silver-status step, UPDATE only) and master_upc_project / master_survey_system /
    # wfm_survey_schedule / master_defect_type (view step: UPC filter, UPC lengths, DB id columns)
    DB_TABLES_DIR = DB_TABLES_DIR
    STATUS_DB_TABLES = ["dlm_defect_case", "udm_defect_reference"]
    # True = keep only UPCs present in master_upc_project (intermediate + view steps): upc_id and the UPC lengths
    # (upc_length_km / upc_lane_length_km) come from it. Follows KEEP_ROWS_WITHOUT_UPC_ID (.env)
    FILTER_BY_PROJECT_MASTER = not KEEP_ROWS_WITHOUT_UPC_ID

    # --- Status ---
    # Silver tables that get defect_reference_id / current_status / final_status, and their
    # udm_defect_reference.defect_collection (ris_view/status.py)
    STATUS_TABLES = {
        ROUGHNESS_TABLES["parent"]: "roughness_parent",
        RUTTING_TABLES["parent"]: "rutting_parent",
        RAVELLING_TABLE: "ravelling_parent",
        POTHOLE_TABLE: "pothole_child_ca",
        CRACKING_TABLES["ca"]: "cracking_child_ca",
    }
    # Silver column matched to udm_defect_reference.defect_id, per status table (within the table's
    # defect_collection and UPC; ris_view/status.py): roughness / rutting parent -> defect_id,
    # cracking / pothole / ravelling -> the silver row id
    STATUS_KEY = {
        ROUGHNESS_TABLES["parent"]: "defect_id",
        RUTTING_TABLES["parent"]: "defect_id",
        RAVELLING_TABLE: "id",
        POTHOLE_TABLE: "id",
        CRACKING_TABLES["ca"]: "id",
    }

    # --- ris_view_data ---
    # Rows with an empty DB id: KEEP_ROWS_WITHOUT_<ID> (.env, common/id_rules.py)
    # Defect types of a survey listed in NO_POTHOLE_FILE (Pothole) / NO_CRACKING_FILE (Cracking) that has no silver
    # rows: their rows are still written (one per pavement group of the survey's other point defect — Cracking for
    # Pothole, Pothole for Cracking — else Asphalt; open and close) with total_defects_ca / affected_length_ca_m /
    # _km = 0. Total sums the other defect types (ris_view/view_table.py).
    ZERO_WHEN_NO_SILVER_ROWS = ["Pothole", "Cracking"]

    # --- Output (file names without .csv) ---
    # <root>/<name>.csv (common/storage.py); the roots are set per survey (common/surveys.py)
    SILVER_STATUS_ROOT = SILVER_STATUS_ROOT          # <status table>.csv: silver rows + status columns
    INTERMEDIATE_ROOT = INTERMEDIATE_ROOT
    INTERMEDIATE_NAME = "intermediate_10m_data"
    KPI_OUTPUT_ROOT = KPI_OUTPUT_ROOT
    RIS_VIEW_DATA_NAME = "ris_view_data"


class RisTrends:
    """RIS trends (ris_kpi.ris_trends): ris_trends_data (+ DB ids), new surveys only (append). Does not use the status
    tables."""
    # UPCs in '/' form. Empty = all UPCs.
    KEEP_UPCS = []
    KEEP_PAVEMENT_TYPES = ["Asphalt", "Cement Concrete", "Hybrid"]

    # --- Input ---
    SILVER_INPUT_DIR = SILVER_INPUT_DIR
    # Roughness / rutting: one row per carriageway (LHS / RHS) per km, 'As per CA'; the threshold is the row's
    # threshold_value (no dlm_threshold_mapping)
    ROUGHNESS_TABLE = ROUGHNESS_TABLES["parent"]
    RUTTING_TABLE = RUTTING_TABLES["parent"]
    # pci_value = mean pci of this table (master_roughness_parent and master_rutting_parent carry the same pci)
    PCI_TABLE = ROUGHNESS_TABLES["parent"]
    # True = keep only UPCs present in master_upc_project (upc_id). Follows KEEP_ROWS_WITHOUT_UPC_ID (.env)
    FILTER_BY_PROJECT_MASTER = not KEEP_ROWS_WITHOUT_UPC_ID
    # DB tables: master_upc_project (UPC filter + upc_id), master_survey_system / wfm_survey_schedule (DB id columns)
    DB_TABLES_DIR = DB_TABLES_DIR
    # Rows with an empty DB id: KEEP_ROWS_WITHOUT_<ID> (.env, common/id_rules.py)
    # True = every survey of the run's silver scope is calculated again and replaces its saved rows, so a re-run
    # survey gets fresh values. False = only surveys not saved yet (append).
    # From .env RIS_TRENDS_REFRESH_SURVEYS
    REFRESH_SURVEYS = env_bool("RIS_TRENDS_REFRESH_SURVEYS", True)

    # --- Output ---
    # ris_trends_data, saved as OUTPUT_ROOT/ris_trends_data.csv (the survey's folder, set per survey:
    # common/surveys.py)
    OUTPUT_ROOT = KPI_OUTPUT_ROOT
    RIS_TRENDS_OUTPUT_NAME = "ris_trends_data"
