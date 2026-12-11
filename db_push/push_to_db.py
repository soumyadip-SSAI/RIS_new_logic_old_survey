"""Push the RIS KPI tables of a set of surveys from S3 into the Postgres DB (standalone, not part of the ris_kpi
pipeline). The surveys are the rows of upc_to_run.csv (UPC_LIST_FILE in .env; --upc-list another CSV), the same list
`ris-kpi run` used; every row needs upc, phase, cycle and zone:

    <gold>/Zone=A/Phase=1/Cycle=1/UPC=N_01001_03002_RJ/ris_view_data.csv    -> <schema>.ris_view_kpi
    <gold>/Zone=A/Phase=1/Cycle=1/UPC=N_01001_03002_RJ/ris_trends_data.csv  -> <schema>.ris_trends_kpi
    <gold> = S3_GOLD_OUTPUT_DIR in .env (default s3://dhms-new-stgae/DHMS/NSV/Gold/Processed_surveys)

The files of all the surveys are stacked into one table each. A survey without its file stops the push before the DB
is touched (run `ris-kpi run` for it first, or leave it out of the list).

For every table (columns: TABLES below):
  1. A CSV row is the same DB row when all its MATCH columns are equal (cast to the DB types, so 1.0 = 1; an empty
     value matches NULL). `id` is not used: the DB keeps its own id.
       ris_view_kpi    survey_source_id, upc, upc_id, phase, cycle, defect_detected_on, survey_id, defect_type,
                       defect_type_id, status, upc_length_km, upc_lane_length_km
       ris_trends_kpi  upc, upc_id, pavement_type, survey_id, survey_source_id, defect_detected_on,
                       roughness_ca_category, roughness_ca_threshold, roughness_irc_category, rutting_ca_category,
                       rutting_ca_threshold, rutting_irc_category
  2. Matched row -> UPDATE only the UPDATE columns + updated_at = now(), and only when one of them differs (rows
     already the same are not touched):
       ris_view_kpi    total_defects_ca, affected_length_ca_m, affected_length_ca_km
       ris_trends_kpi  pci_value, roughness_average_mm_km, average_rutting_depth_mm, lane_length_roughness_ca,
                       lane_length_rutting_ca
     No DB row -> INSERT only the INSERT columns (id / created_at / updated_at and every other DB column: the DB
     default, else NULL):
       ris_view_kpi    the match columns + total_defects_ca, affected_length_ca_m, affected_length_ca_km
       ris_trends_kpi  upc, upc_id, pavement_type, survey_id, survey_source_id, pci_value, roughness_average_mm_km,
                       average_rutting_depth_mm, defect_detected_on, roughness / rutting CA / IRC category,
                       threshold and lane_length columns (no phase / cycle)
     Two CSV rows with the same match columns stop the table; a CSV row matching several DB rows (duplicates
     already in the DB) stops the push (listed).
  3. DRY_RUN (default True): nothing is written. The DB is only read (SELECT), every value is cast to its DB column type
     (so a value the DB would reject is reported now), and the planned changes are saved to dry_run_output/:
       <table>_insert.csv            rows that would be inserted (insert columns)
       <table>_update_changes.csv    one line per changed cell of the updated rows: DB id, match columns, column,
                                     db_value, new_value
     With DRY_RUN False, all tables are written in ONE transaction: committed only when every table succeeds,
     otherwise rolled back (the DB is left unchanged).

DB credentials come from environment variables, or from .env in the repository root (keys committed empty;
the values are filled in on the server only, never committed):
    DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASSWORD, DB_SCHEMA

Usage (from the repo root, with the project venv active):
    python db_push/push_to_db.py                      # dry run (DRY_RUN below)
    python db_push/push_to_db.py --dry-run false      # actually insert / update
    python db_push/push_to_db.py --only ris_view      # one table only (ris_view / ris_trends)
    python db_push/push_to_db.py --upc-list other.csv  # the surveys of another CSV
    python db_push/push_to_db.py --view-csv a.csv --trends-csv b.csv   # local CSVs instead of the survey folders
    python db_push/push_to_db.py --update-lane-length  # ris_view: match without upc_lane_length_km and UPDATE it
                                                       # (surveys re-run after a master lane_length_km correction;
                                                       # list only those surveys)

Run log: everything printed (and an error's traceback) also goes to push[_dry-run]_<YYYY-MM-DD_HHMMSS>.log in the log
folder of every survey of the list, logs/N_01001_03002_RJ_P1_C1_A/ in the repository root (LOG_DIR in .env), copied to
<LOG_S3_URI>/N_01001_03002_RJ_P1_C1_A/ (s3://dhms-new-stgae/DHMS/NSV/Gold/Processed_surveys/logs/) at the end.
"""
import argparse
import io
import logging
import os
import re
import sys
import traceback
import uuid
from datetime import datetime
from pathlib import Path

import boto3
import pandas as pd
import psycopg2
from psycopg2 import sql
from psycopg2.extras import execute_values

# ---------------------------------------------------------------------------------------------------------------------
# Settings
# ---------------------------------------------------------------------------------------------------------------------
DRY_RUN = True                     # True: read and report only. False: insert / update in the DB (or --dry-run false)

# Folder with one sub-folder per survey: S3_GOLD_OUTPUT_DIR from .env (read in main), else this default
DEFAULT_GOLD_DIR = "s3://dhms-new-stgae/DHMS/NSV/Gold/Processed_surveys"
VIEW_MATCH = ["survey_source_id", "upc", "upc_id", "phase", "cycle", "defect_detected_on", "survey_id",
              "defect_type", "defect_type_id", "status", "upc_length_km", "upc_lane_length_km"]
VIEW_VALUES = ["total_defects_ca", "affected_length_ca_m", "affected_length_ca_km"]
TRENDS_MATCH = ["upc", "upc_id", "pavement_type", "survey_id", "survey_source_id", "defect_detected_on",
                "roughness_ca_category", "roughness_ca_threshold", "roughness_irc_category",
                "rutting_ca_category", "rutting_ca_threshold", "rutting_irc_category"]
TABLES = {
    # file: CSV in the survey folder; table: DB table
    # insert: the only columns written for a new row (id / created_at / updated_at: the DB defaults)
    # match:  a CSV row is the same DB row when all these columns are equal (empty = empty, i.e. NULL = NULL)
    # update: the columns changed on a matched row (+ updated_at = now()), only when one of them differs
    "ris_view": {
        "file": "ris_view_data.csv", "table": "ris_view_kpi",
        "insert": VIEW_MATCH + VIEW_VALUES,
        "match": VIEW_MATCH,
        "update": VIEW_VALUES,
    },
    "ris_trends": {
        "file": "ris_trends_data.csv", "table": "ris_trends_kpi",
        "insert": ["upc", "upc_id", "pavement_type", "survey_id", "survey_source_id", "pci_value",
                   "roughness_average_mm_km", "average_rutting_depth_mm", "defect_detected_on",
                   "roughness_ca_category", "roughness_ca_threshold", "lane_length_roughness_ca",
                   "roughness_irc_category", "roughness_irc_threshold", "lane_length_roughness_irc",
                   "rutting_ca_category", "rutting_ca_threshold", "lane_length_rutting_ca",
                   "rutting_irc_category", "rutting_irc_threshold", "lane_length_rutting_irc"],
        "match": TRENDS_MATCH,
        "update": ["pci_value", "roughness_average_mm_km", "average_rutting_depth_mm", "lane_length_roughness_ca",
                   "lane_length_rutting_ca"],
    },
}
LANE_LENGTH = "upc_lane_length_km"         # --update-lane-length: updated instead of matched (ris_view)
TOUCHED = "updated_at"                     # set to now() on every updated row
KEY = "id"                                 # only shown in the report (the DB row's id); never pushed
PAGE_SIZE = 1000                           # rows per SQL statement
HERE = Path(__file__).resolve().parent
ENV_FILE = HERE.parent / ".env"            # repository root .env (shared with the ris_kpi run settings)
PREVIEW_DIR = HERE / "dry_run_output"
SAMPLE_ROWS = 5                            # rows / changes printed per table

INT_TYPES = {"smallint", "integer", "bigint"}

log = logging.getLogger("push_to_db")


def table_settings(update_lane_length=False):
    """TABLES; update_lane_length: ris_view rows are matched WITHOUT upc_lane_length_km, which becomes an update
    column. For surveys already in the DB whose master_upc_project lane_length_km was corrected afterwards: their rows
    are updated to the new lane length instead of inserted again (matching on the old value would find no row).
    Applies to every survey of the list, so list only those surveys. ris_trends does not use the master lane length."""
    if not update_lane_length:
        return TABLES
    tables = {name: dict(cfg) for name, cfg in TABLES.items()}
    view = tables["ris_view"]
    view["match"] = [c for c in view["match"] if c != LANE_LENGTH]
    view["update"] = view["update"] + [LANE_LENGTH]
    return tables


# ---------------------------------------------------------------------------------------------------------------------
# Inputs
# ---------------------------------------------------------------------------------------------------------------------
def load_env(path=ENV_FILE):
    """KEY=VALUE lines of path into os.environ (variables already set win)."""
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


def db_settings():
    missing = [k for k in ("DB_HOST", "DB_NAME", "DB_USER", "DB_PASSWORD") if not os.environ.get(k)]
    if missing:
        sys.exit(f"Missing DB settings {missing}: set them in {ENV_FILE} or as environment variables")
    return {"host": os.environ["DB_HOST"], "port": int(os.environ.get("DB_PORT") or "5432"),
            "dbname": os.environ["DB_NAME"], "user": os.environ["DB_USER"], "password": os.environ["DB_PASSWORD"]}


def gold_dir():
    """S3_GOLD_OUTPUT_DIR (same .env key as the ris_kpi run), else DEFAULT_GOLD_DIR."""
    return (os.environ.get("S3_GOLD_OUTPUT_DIR") or "").strip().rstrip("/") or DEFAULT_GOLD_DIR


# --- Surveys: the same names as ris_kpi/common/surveys.py (tests/test_surveys.py checks they agree) ---
SURVEY_COLUMNS = {"zone": "Zone", "phase": "Phase", "cycle": "Cycle", "upc": "UPC"}


def _clean(key, value):
    """One survey value: trimmed, phase / cycle '2' (not '2.0'), UPC in '/' form, a 'Zone=A' style prefix dropped."""
    value = str(value or "").strip()
    if value.lower().startswith(f"{key.lower()}="):
        value = value[len(key) + 1:].strip()
    if key in ("Phase", "Cycle") and value.endswith(".0"):
        value = value[:-2]
    return value.replace("_", "/") if key == "UPC" else value


def upc_list_file():
    """UPC_LIST_FILE from .env (relative to the repository root, or absolute), default upc_to_run.csv."""
    path = Path((os.environ.get("UPC_LIST_FILE") or "upc_to_run.csv").strip())
    return path if path.is_absolute() else HERE.parent / path


def read_surveys(path):
    """The rows of the survey list -> [{"Zone", "Phase", "Cycle", "UPC"}] (empty rows and duplicates dropped)."""
    df = pd.read_csv(path, dtype=str, encoding="utf-8-sig", keep_default_na=False, skipinitialspace=True)
    df.columns = [str(c).strip().lower() for c in df.columns]
    missing = [c for c in SURVEY_COLUMNS if c not in df.columns]
    if missing:
        raise ValueError(f"{path}: missing column(s) {missing} (needed: {', '.join(SURVEY_COLUMNS)})")
    surveys = []
    for row in df[list(SURVEY_COLUMNS)].to_dict("records"):
        survey = {key: _clean(key, row[col]) for col, key in SURVEY_COLUMNS.items()}
        if any(survey.values()) and survey not in surveys:
            if not all(survey.values()):
                raise ValueError(f"{path}: every row needs upc, phase, cycle and zone: {row}")
            surveys.append(survey)
    if not surveys:
        raise ValueError(f"{path} lists no survey")
    return surveys


def survey_folder(survey):
    """'Zone=A/Phase=1/Cycle=1/UPC=N_01001_03002_RJ' (the survey's output folder under the gold folder)."""
    return "/".join(f"{key}={survey[key].replace('/', '_') if key == 'UPC' else survey[key]}"
                    for key in ("Zone", "Phase", "Cycle", "UPC"))


def log_folder(survey):
    """'N_01001_03002_RJ_P1_C1_A' (the survey's log folder)."""
    return f"{survey['UPC'].replace('/', '_')}_P{survey['Phase']}_C{survey['Cycle']}_{survey['Zone']}"


def describe(survey):
    return f"{survey['UPC']} phase {survey['Phase']} cycle {survey['Cycle']} zone {survey['Zone']}"


def read_surveys_table(cfg, surveys, gold):
    """(the table's CSVs of every survey stacked, list of missing files). Prints the rows per survey."""
    frames, missing = [], []
    for survey in surveys:
        source = f"{gold}/{survey_folder(survey)}/{cfg['file']}"
        try:
            df = read_csv(source)
        except Exception as e:
            if not _is_missing(e):
                raise
            print(f"!! {describe(survey)}: no {source}")
            missing.append(source)
            continue
        print(f"   {describe(survey)}: {len(df):,} rows  ({source})")
        frames.append(df)
    if not frames:
        return pd.DataFrame(), missing
    columns = list(dict.fromkeys(c for df in frames for c in df.columns))
    return pd.concat([df.reindex(columns=columns) for df in frames], ignore_index=True), missing


def _is_missing(error):
    """A file that does not exist (local, or S3 NoSuchKey / 404)."""
    if isinstance(error, FileNotFoundError):
        return True
    code = str(getattr(error, "response", {}).get("Error", {}).get("Code", ""))
    return code in {"NoSuchKey", "404", "NotFound"}


def read_csv(source):
    """CSV (S3 URI or local path) with every value as text; empty cells -> None."""
    if str(source).startswith("s3://"):
        bucket, key = str(source)[5:].split("/", 1)
        body = boto3.client("s3").get_object(Bucket=bucket, Key=key)["Body"].read()
        df = pd.read_csv(io.BytesIO(body), dtype=str, keep_default_na=False, encoding="utf-8-sig")
    else:
        df = pd.read_csv(source, dtype=str, keep_default_na=False, encoding="utf-8-sig")
    return df.astype(object).map(_text)


# ---------------------------------------------------------------------------------------------------------------------
# DB metadata
# ---------------------------------------------------------------------------------------------------------------------
def db_columns(cur, schema, table):
    """{column: {"type", "not_null", "has_default", "writable"}} in table order; {} when the table does not exist."""
    cur.execute("""
        SELECT a.attname, format_type(a.atttypid, a.atttypmod), a.attnotnull, a.atthasdef,
               a.attgenerated = '' AND a.attidentity <> 'a'
        FROM pg_attribute a
        JOIN pg_class c ON c.oid = a.attrelid
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = %s AND c.relname = %s AND a.attnum > 0 AND NOT a.attisdropped
        ORDER BY a.attnum""", (schema, table))
    return {name: {"type": typ, "not_null": not_null, "has_default": has_default, "writable": writable}
            for name, typ, not_null, has_default, writable in cur.fetchall()}


# ---------------------------------------------------------------------------------------------------------------------
# Values
# ---------------------------------------------------------------------------------------------------------------------
def _text(v):
    """Text value, or None for an empty cell (pandas may hold an empty cell as None or NaN)."""
    return v if isinstance(v, str) and v.strip() != "" else None


def _int_text(v):
    """'12.0' -> '12' for integer columns (pandas writes whole numbers of float columns with .0)."""
    if _text(v) is None:
        return None
    m = re.fullmatch(r"\s*(-?\d+)\.0*\s*", v)
    return m.group(1) if m else v


def _uuid_text(v):
    """Canonical uuid text (lower case, with dashes), so CSV ids compare with the DB's id::text; invalid left as is."""
    if _text(v) is None:
        return None
    try:
        return str(uuid.UUID(v.strip()))
    except ValueError:
        return v


def normalise(df, columns):
    df = df.copy()
    for col in df.columns:
        typ = columns[col]["type"]
        if typ in INT_TYPES:
            df[col] = df[col].map(_int_text)
        elif typ == "uuid":
            df[col] = df[col].map(_uuid_text)
    return df


def rows_of(df, cols):
    return [tuple(_text(x) for x in row) for row in df[cols].itertuples(index=False, name=None)]


def chunks(items, size=PAGE_SIZE):
    for i in range(0, len(items), size):
        yield items[i:i + size]


def values_template(cols, columns):
    """(%s::type, ...) so every CSV text value is cast to its DB column type."""
    return "(" + ", ".join(f"%s::{columns[c]['type']}" for c in cols) + ")"


def ident_list(cols):
    return sql.SQL(", ").join(sql.Identifier(c) for c in cols)


# ---------------------------------------------------------------------------------------------------------------------
# Plan (read only)
# ---------------------------------------------------------------------------------------------------------------------
def _usable(cols, columns):
    return [c for c in cols if c in columns and columns[c]["writable"]]


def plan_table(cur, name, cfg, schema, source, df):
    """Everything needed to push one table (df: its rows, read from source); None when it cannot be pushed (reason
    printed)."""
    table = cfg["table"]
    print(f"\n{'=' * 100}\n{name}: {source}  ->  {schema}.{table}\n{'=' * 100}")
    print(f"CSV: {len(df):,} rows")

    columns = db_columns(cur, schema, table)
    if not columns:
        print(f"!! Table {schema}.{table} not found - skipped")
        return None
    listed = list(dict.fromkeys(cfg["insert"] + cfg["match"] + cfg["update"]))
    not_in_csv = [c for c in listed if c not in df.columns]
    if not_in_csv:
        print(f"!! Columns missing from the CSV - table skipped: {not_in_csv}")
        return None
    match_cols = cfg["match"]
    bad_match = [c for c in match_cols if c not in _usable(match_cols, columns)]
    if bad_match:
        print(f"!! Match columns not in the DB table - table skipped: {bad_match}")
        return None
    insert_cols, update_cols = _usable(cfg["insert"], columns), _usable(cfg["update"], columns)
    skipped = [c for c in cfg["insert"] + cfg["update"] if c not in insert_cols + update_cols]
    if skipped:
        print(f"!! Columns not in the DB table (or not writable) - not pushed: {list(dict.fromkeys(skipped))}")
    touch = TOUCHED in columns and columns[TOUCHED]["writable"]
    print(f"INSERT columns ({len(insert_cols)}): {insert_cols}")
    print(f"MATCH  columns ({len(match_cols)}): {match_cols}")
    print(f"UPDATE columns ({len(update_cols)}): {update_cols}" + (f" + {TOUCHED} = now()" if touch else
                                                                  f" (no {TOUCHED} column in the DB table)"))
    not_inserted = [c for c in columns if c not in insert_cols]
    print("DB columns not inserted (DB default, else NULL): " + ", ".join(
        f"{c} ({'default' if columns[c]['has_default'] else 'NULL'})" for c in not_inserted))

    used = list(dict.fromkeys(insert_cols + match_cols + update_cols))
    df = normalise(df[used], columns).reset_index(drop=True)
    dup = df.duplicated(match_cols, keep=False)
    if dup.any():
        print(f"!! {int(dup.sum())} CSV rows share the same match columns - table skipped:\n"
              f"{df.loc[dup, match_cols].head(10).to_string(index=False)}")
        return None

    # '=' for a column never empty in the CSV (fast join), IS NOT DISTINCT FROM (NULL = NULL) for the others
    null_safe = [c for c in match_cols if df[c].isna().any()]
    plan = {"name": name, "table": table, "schema": schema, "columns": columns, "insert_cols": insert_cols,
            "match_cols": match_cols, "update_cols": update_cols, "null_safe": null_safe, "touch": touch, "ok": True,
            "inserts": df.iloc[0:0][insert_cols], "updates": df.iloc[0:0], "same": 0,
            "changes": pd.DataFrame(columns=[KEY] + match_cols + ["column", "db_value", "new_value"])}
    if not match_rows(cur, plan, df):
        return plan

    # NOT NULL checks (the DB would reject the statement)
    for col in insert_cols:
        n = int(plan["inserts"][col].isna().sum())
        if columns[col]["not_null"] and n:
            plan["ok"] = False
            print(f"!! {col} is NOT NULL in the DB but empty in {n} insert rows")
    for col in update_cols:
        n = int(plan["updates"][col].isna().sum())
        if columns[col]["not_null"] and n:
            plan["ok"] = False
            print(f"!! {col} is NOT NULL in the DB but empty in {n} update rows")
    required = [c for c in not_inserted if columns[c]["not_null"] and not columns[c]["has_default"]]
    if required and len(plan["inserts"]):
        plan["ok"] = False
        print(f"!! DB columns NOT NULL without a default and not inserted - inserts will fail: {required}")

    check_foreign_keys(cur, plan)
    check_inserts(cur, plan)
    return plan


def _conditions(plan, t, v):
    """t (DB row) and v (CSV row) have the same match columns."""
    return sql.SQL(" AND ").join(
        sql.SQL("{t}.{c} IS NOT DISTINCT FROM {v}.{c}" if c in plan["null_safe"] else "{t}.{c} = {v}.{c}").format(
            t=t, v=v, c=sql.Identifier(c)) for c in plan["match_cols"])


def match_rows(cur, plan, df):
    """Find the DB row of every CSV row on the match columns (values cast to the DB types, so 1.0 = 1):
    no DB row -> INSERT, one -> UPDATE when an update column differs (else left as it is), several -> not pushed
    (the DB already holds duplicates of that row). Returns False when the DB rejected the values."""
    match_cols, update_cols, columns = plan["match_cols"], plan["update_cols"], plan["columns"]
    cols = ["_row"] + match_cols + update_cols
    work = df.assign(_row=[str(i) for i in range(len(df))])
    t, v = sql.Identifier("t"), sql.Identifier("v")
    key = sql.SQL("{t}.{k}::text").format(t=t, k=sql.Identifier(KEY)) if KEY in columns else sql.SQL("NULL")
    diffs = [sql.SQL("{t}.{c}::text, {v}.{c}::text, {t}.{c} IS DISTINCT FROM {v}.{c}").format(
        t=t, v=v, c=sql.Identifier(c)) for c in update_cols]
    query = sql.SQL("SELECT {v}._row, {key}{diffs} FROM (VALUES %s) AS v({cols}) "
                    "JOIN {schema}.{table} AS t ON {cond}").format(
        v=v, key=key, diffs=sql.SQL("").join(sql.SQL(", ") + d for d in diffs), cols=ident_list(cols),
        schema=sql.Identifier(plan["schema"]), table=sql.Identifier(plan["table"]),
        cond=_conditions(plan, t, v)).as_string(cur)
    template = "(%s::integer, " + values_template(match_cols + update_cols, columns)[1:]
    found = []
    try:
        for part in chunks(rows_of(work, cols)):
            found += execute_values(cur, query, part, template=template, page_size=len(part), fetch=True)
    except psycopg2.Error as e:
        cur.connection.rollback()
        plan["ok"] = False
        print(f"!! CSV values rejected by the DB (cast to the column types): {str(e).strip()}")
        return False

    hits = pd.Series([r[0] for r in found], dtype="int64").value_counts()
    several = hits[hits > 1].index
    if len(several):
        plan["ok"] = False
        print(f"!! {len(several)} CSV rows match more than one DB row (duplicates already in the DB) - fix first:\n"
              f"{df.loc[sorted(several), plan['match_cols']].head(10).to_string(index=False)}")
    plan["inserts"] = df.loc[~df.index.isin(hits.index), plan["insert_cols"]]

    changes, changed_rows = [], set()
    for row in found:
        if row[0] in several:
            continue
        for i, col in enumerate(update_cols):
            db_value, new_value, differs = row[2 + 3 * i: 5 + 3 * i]
            if differs:
                changed_rows.add(row[0])
                changes.append([row[1]] + df.loc[row[0], match_cols].tolist() + [col, db_value, new_value])
    plan["updates"] = df.loc[sorted(changed_rows)]
    plan["same"] = int((hits == 1).sum()) - len(changed_rows)
    plan["changes"] = pd.DataFrame(changes, columns=[KEY] + match_cols + ["column", "db_value", "new_value"])
    print(f"Plan: INSERT {len(plan['inserts']):,} rows (no DB row with the same match columns), "
          f"UPDATE {len(plan['updates']):,} rows (values differ), {plan['same']:,} rows already the same "
          f"(not touched)" + (f", {len(several)} rows with several DB rows (not pushed)" if len(several) else ""))
    if changes:
        print("Changed cells per column: " + ", ".join(f"{c}={n:,}" for c, n in
                                                         plan["changes"]["column"].value_counts().items()))
    return True


def foreign_keys(cur, schema, table):
    """[(column, referenced schema, referenced table, referenced column)] of the single-column foreign keys."""
    cur.execute("""
        SELECT a.attname, rn.nspname, rc.relname, ra.attname
        FROM pg_constraint k
        JOIN pg_class c ON c.oid = k.conrelid JOIN pg_namespace n ON n.oid = c.relnamespace
        JOIN pg_class rc ON rc.oid = k.confrelid JOIN pg_namespace rn ON rn.oid = rc.relnamespace
        JOIN pg_attribute a ON a.attrelid = k.conrelid AND a.attnum = k.conkey[1]
        JOIN pg_attribute ra ON ra.attrelid = k.confrelid AND ra.attnum = k.confkey[1]
        WHERE k.contype = 'f' AND n.nspname = %s AND c.relname = %s AND cardinality(k.conkey) = 1""",
                (schema, table))
    return cur.fetchall()


def check_foreign_keys(cur, plan):
    """Every inserted value of a foreign-key column must exist in the referenced table (else the DB rejects the row).
    Updated rows already exist and only change value columns."""
    rows = plan["inserts"]
    for col, ref_schema, ref_table, ref_col in foreign_keys(cur, plan["schema"], plan["table"]):
        if col not in plan["insert_cols"]:
            continue
        values = sorted({v for v in rows[col] if isinstance(v, str)})
        if not values:
            continue
        cur.execute(sql.SQL("SELECT x FROM unnest(%s::text[]) AS x WHERE NOT EXISTS "
                            "(SELECT 1 FROM {}.{} r WHERE r.{}::text = x)").format(
            sql.Identifier(ref_schema), sql.Identifier(ref_table), sql.Identifier(ref_col)), (values,))
        missing = [r[0] for r in cur.fetchall()]
        if missing:
            plan["ok"] = False
            n_rows = int(rows[col].isin(missing).sum())
            print(f"!! {col}: {len(missing)} value(s) not in {ref_schema}.{ref_table}.{ref_col} "
                  f"({n_rows} rows would be rejected): {missing[:10]}")
        else:
            print(f"Foreign key {col} -> {ref_table}.{ref_col}: all {len(values)} value(s) found")


def check_inserts(cur, plan):
    """Cast every insert value to its DB type (SELECT only): a value the DB would reject is reported here."""
    inserts, cols = plan["inserts"], plan["insert_cols"]
    if inserts.empty:
        return
    query = sql.SQL("SELECT count(*) FROM (VALUES %s) AS v({})").format(ident_list(cols)).as_string(cur)
    try:
        for part in chunks(rows_of(inserts, cols)):
            execute_values(cur, query, part, template=values_template(cols, plan["columns"]), page_size=len(part))
        print(f"Insert values: all {len(inserts):,} rows cast to the DB column types")
    except psycopg2.Error as e:
        cur.connection.rollback()
        plan["ok"] = False
        print(f"!! Insert values rejected by the DB: {str(e).strip()}")


def report(plan):
    """Samples on screen + the full planned changes in dry_run_output/."""
    PREVIEW_DIR.mkdir(exist_ok=True)
    inserts, changes, table = plan["inserts"], plan["changes"], plan["table"]
    ins_path, chg_path = PREVIEW_DIR / f"{table}_insert.csv", PREVIEW_DIR / f"{table}_update_changes.csv"
    inserts.to_csv(ins_path, index=False)
    changes.to_csv(chg_path, index=False)
    if not inserts.empty:
        print(f"\nFirst {min(SAMPLE_ROWS, len(inserts))} rows to INSERT:\n"
              f"{inserts.head(SAMPLE_ROWS).to_string(index=False)}")
    if not changes.empty:
        print(f"\nFirst {min(SAMPLE_ROWS * 2, len(changes))} changed cells to UPDATE:\n"
              f"{changes.head(SAMPLE_ROWS * 2).to_string(index=False)}")
    print(f"\nFull plan: {ins_path}\n           {chg_path}")


# ---------------------------------------------------------------------------------------------------------------------
# Write (DRY_RUN False)
# ---------------------------------------------------------------------------------------------------------------------
def write_table(cur, plan):
    """UPDATE the matched rows whose values differ (update columns + updated_at = now()), INSERT the new rows (insert
    columns only). Returns (updated, inserted) row counts."""
    schema, table, columns = plan["schema"], plan["table"], plan["columns"]
    match_cols, update_cols, insert_cols = plan["match_cols"], plan["update_cols"], plan["insert_cols"]
    target = sql.SQL("{}.{}").format(sql.Identifier(schema), sql.Identifier(table))
    t, v = sql.Identifier("t"), sql.Identifier("v")
    updated = inserted = 0

    if not plan["updates"].empty and update_cols:
        cols = match_cols + update_cols
        sets = [sql.SQL("{c} = {v}.{c}").format(c=sql.Identifier(c), v=v) for c in update_cols]
        if plan["touch"]:
            sets.append(sql.SQL("{} = now()").format(sql.Identifier(TOUCHED)))
        differs = sql.SQL(" OR ").join(sql.SQL("{t}.{c} IS DISTINCT FROM {v}.{c}").format(t=t, v=v, c=sql.Identifier(c))
                                       for c in update_cols)
        query = sql.SQL("UPDATE {target} AS t SET {sets} FROM (VALUES %s) AS v({cols}) WHERE {cond} AND ({differs})"
                        ).format(target=target, sets=sql.SQL(", ").join(sets), cols=ident_list(cols),
                                 cond=_conditions(plan, t, v), differs=differs).as_string(cur)
        for part in chunks(rows_of(plan["updates"], cols)):
            execute_values(cur, query, part, template=values_template(cols, columns), page_size=len(part))
            updated += cur.rowcount

    if not plan["inserts"].empty:
        query = sql.SQL("INSERT INTO {target} ({cols}) VALUES %s").format(target=target, cols=ident_list(insert_cols)) \
            .as_string(cur)
        for part in chunks(rows_of(plan["inserts"], insert_cols)):
            execute_values(cur, query, part, template=values_template(insert_cols, columns), page_size=len(part))
            inserted += cur.rowcount
    return updated, inserted


# ---------------------------------------------------------------------------------------------------------------------
def parse_args():
    p = argparse.ArgumentParser(description="Push ris_view_data / ris_trends_data of the listed surveys to the DB")
    p.add_argument("--dry-run", choices=["true", "false"], default=None,
                   help=f"true: report only, false: write to the DB (default: DRY_RUN = {DRY_RUN})")
    p.add_argument("--only", choices=list(TABLES), action="append", help="push only this table (repeatable)")
    p.add_argument("--upc-list", help="surveys of this CSV (upc, phase, cycle, zone) instead of UPC_LIST_FILE")
    p.add_argument("--view-csv", help="local ris_view_data.csv instead of the survey folders")
    p.add_argument("--trends-csv", help="local ris_trends_data.csv instead of the survey folders")
    p.add_argument("--update-lane-length", action="store_true",
                   help="ris_view: match without upc_lane_length_km and update it (surveys whose master lane length "
                        "was corrected after their push; list only those surveys)")
    return p.parse_args()


def main(args=None):
    args = args or parse_args()
    dry_run = DRY_RUN if args.dry_run is None else args.dry_run == "true"
    sources = {"ris_view": args.view_csv, "ris_trends": args.trends_csv}
    update_lane_length = getattr(args, "update_lane_length", False)
    tables = table_settings(update_lane_length)
    load_env()
    gold = gold_dir()
    surveys = survey_list(args)
    settings = db_settings()
    schema = os.environ.get("DB_SCHEMA") or "public"
    print(f"{'DRY RUN - nothing is written to the DB' if dry_run else 'LIVE RUN - the DB will be changed'}\n"
          f"DB: {settings['user']}@{settings['host']}:{settings['port']}/{settings['dbname']} schema {schema}\n"
          f"Surveys ({len(surveys)}) under {gold}:\n" + "\n".join(f"   {describe(s)}" for s in surveys))
    if update_lane_length:
        print(f"--update-lane-length: ris_view rows matched without {LANE_LENGTH}, which is UPDATED on the matched "
              "rows (every survey listed above)")

    # --- the CSVs, before the DB is touched ---
    data, missing = {}, []
    for name, cfg in tables.items():
        if args.only and name not in args.only:
            continue
        if sources[name]:
            data[name] = (sources[name], read_csv(sources[name]))
            continue
        print(f"\n{name}: {cfg['file']} of every survey")
        df, gone = read_surveys_table(cfg, surveys, gold)
        missing += gone
        data[name] = (f"{cfg['file']} of {len(surveys)} survey(s), {len(df):,} rows", df)
    if missing:
        print(f"\n!! {len(missing)} file(s) missing (see above) - nothing pushed. Run `ris-kpi run` for those surveys "
              "or take them out of the list.")
        return 1

    conn = psycopg2.connect(connect_timeout=15, application_name="ris_kpi_db_push", **settings)
    try:
        with conn.cursor() as cur:
            plans = []
            for name, cfg in tables.items():
                if name not in data:
                    continue
                plan = plan_table(cur, name, cfg, schema, *data[name])
                if plan is not None:
                    report(plan)
                    plans.append(plan)
            conn.rollback()                       # the plan only read; end that transaction

            bad = [p["name"] for p in plans if not p["ok"]]
            print(f"\n{'=' * 100}")
            if dry_run:
                for p in plans:
                    print(f"{p['table']}: would INSERT {len(p['inserts']):,}, UPDATE {len(p['updates']):,} rows "
                          f"({p['same']:,} matched rows already the same, not touched)")
                print("DRY RUN done - nothing written." + (f" Fix first: {bad}" if bad else
                                                             " Run with --dry-run false to write."))
                return 1 if bad else 0
            if bad:
                print(f"Not written: values rejected for {bad} (see !! above). The DB is unchanged.")
                return 1

            for p in plans:                       # one transaction for all tables
                updated, inserted = write_table(cur, p)
                print(f"{p['table']}: UPDATED {updated:,}, INSERTED {inserted:,} rows")
            conn.commit()
            print("Committed.")
            return 0
    except Exception:
        conn.rollback()
        print("!! Error - rolled back, the DB is unchanged.")
        raise
    finally:
        conn.close()


# ---------------------------------------------------------------------------------------------------------------------
# Run log: everything printed goes to the screen and to push[_dry-run]_<time>.log in the log folder of every survey,
# <LOG_DIR>/N_01001_03002_RJ_P1_C1_A/, copied to <LOG_S3_URI>/N_01001_03002_RJ_P1_C1_A/
# ---------------------------------------------------------------------------------------------------------------------
DEFAULT_LOG_S3_URI = "s3://dhms-new-stgae/DHMS/NSV/Gold/Processed_surveys/logs"     # same key and default as the ris-kpi run logs


class _Tee:
    """A console stream that also writes every line into the log file."""
    def __init__(self, stream, file):
        self.stream, self.file = stream, file

    def write(self, text):
        self.stream.write(text)
        self.file.write(text)
        return len(text)

    def flush(self):
        self.stream.flush()
        self.file.flush()

    def __getattr__(self, name):
        return getattr(self.stream, name)


def survey_list(args):
    """The surveys to push: args.surveys when already read (run_logged), else --upc-list / UPC_LIST_FILE."""
    if getattr(args, "surveys", None):
        return args.surveys
    load_env()
    return read_surveys(getattr(args, "upc_list", None) or upc_list_file())


def log_settings(dry_run, now=None):
    """(local LOG_DIR, log file name, S3 log folder or '') from .env: LOG_DIR (default logs), LOG_S3_URI (S3 runs
    only)."""
    load_env()
    log_dir = Path((os.environ.get("LOG_DIR") or "logs").strip())
    log_dir = log_dir if log_dir.is_absolute() else HERE.parent / log_dir
    storage = (os.environ.get("RIS_KPI_STORAGE") or "s3").strip().lower()
    s3_uri = os.environ.get("LOG_S3_URI", DEFAULT_LOG_S3_URI) if storage == "s3" else ""
    name = f"push{'_dry-run' if dry_run else ''}_{(now or datetime.now()):%Y-%m-%d_%H%M%S}.log"
    return log_dir, name, s3_uri.strip().rstrip("/")


def copy_log(path, uri, folder=""):
    """Upload the log file to <uri>/<folder>/<file name>; returns the S3 URI (None when uri is empty)."""
    if not uri:
        return None
    bucket, _, prefix = uri[len("s3://"):].partition("/")
    key = "/".join(part for part in (prefix.strip("/"), folder, path.name) if part)
    boto3.client("s3").upload_file(str(path), bucket, key)
    return f"s3://{bucket}/{key}"


def run_logged():
    """main() with its output also in the log file of every survey; the files are copied to S3 also when the push
    fails. A survey list that cannot be read: the log goes directly into LOG_DIR / LOG_S3_URI."""
    args = parse_args()
    dry_run = DRY_RUN if args.dry_run is None else args.dry_run == "true"
    log_dir, name, uri = log_settings(dry_run)
    list_error = None
    try:
        args.surveys = survey_list(args)
    except Exception as e:                           # reported inside the log below
        args.surveys, list_error = [], e
    folders = [log_folder(s) for s in args.surveys] or [""]
    path = log_dir / folders[0] / name
    path.parent.mkdir(parents=True, exist_ok=True)
    code = 1
    with open(path, "w", encoding="utf-8") as f:
        console = sys.stdout, sys.stderr
        sys.stdout, sys.stderr = _Tee(console[0], f), _Tee(console[1], f)
        try:
            print(f"Log file: {name} in the log folder of {len(args.surveys)} survey(s): {', '.join(folders)}")
            if list_error is not None:
                raise list_error
            code = main(args)
        except SystemExit as e:                      # e.g. missing DB settings: the message goes into the log too
            if isinstance(e.code, str):
                print(e.code, file=sys.stderr)
                code = 1
            else:
                code = e.code or 0
        except Exception:
            traceback.print_exc()
            code = 1
        finally:
            print(f"push {'done' if code == 0 else 'FAILED'} (exit code {code}) | log: {name}")
            sys.stdout.flush()
            sys.stdout, sys.stderr = console
    for folder in folders:
        local = log_dir / folder / name
        if local != path:
            local.parent.mkdir(parents=True, exist_ok=True)
            local.write_bytes(path.read_bytes())
        print(f"Log: {local}")
        try:
            copied = copy_log(local, uri, folder)
            if copied:
                print(f"Log copied to {copied}")
        except Exception as e:                       # never change the push result because of its log copy
            print(f"!! Log not copied to {uri}/{folder}: {e}", file=sys.stderr)
    return code


if __name__ == "__main__":
    sys.exit(run_logged())
