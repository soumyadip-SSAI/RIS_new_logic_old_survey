"""Shared by the DB id columns of both pipelines (ris_view/db_ids.py, ris_trends/db_ids.py) and by the new / existing
survey logic (ris_view/incremental.py, ris_trends/append.py): key normalisation, DB lookups, id-preserving left joins
and the survey key.

Every lookup is de-duplicated on its key (keep first), so the joins never add rows; a row whose id is not found is
kept with an empty id.
"""
import hashlib
import logging

import pandas as pd

from ris_kpi.common.keys import upc_slash

log = logging.getLogger(__name__)

# --- key normalisation -----------------------------------------------------------------------------------------

def key_text(series):
    """Phase / cycle keys as text, '2.0' -> '2'."""
    return series.astype("string").str.strip().str.replace(r"\.0$", "", regex=True)


def date_text(series):
    """Date keys as 'YYYY-MM-DD'."""
    return pd.to_datetime(series, errors="coerce").dt.strftime("%Y-%m-%d").astype("string")


def survey_key(df, columns):
    """'upc|phase|cycle|YYYY-MM-DD' per row; columns = [upc, phase, cycle, date] column names of df.
    upc in '/' form, phase / cycle as '2' (not '2.0'), date as its first 10 characters (no datetime parse:
    silver dates can be out of the pandas range)."""
    upc, phase, cycle, day = (df[c].astype("string").str.strip() for c in columns)
    parts = [upc_slash(upc), phase.str.replace(r"\.0$", "", regex=True),
             cycle.str.replace(r"\.0$", "", regex=True), day.str[:10]]
    return parts[0].str.cat(parts[1:], sep="|", na_rep="")


# --- lookups ---------------------------------------------------------------------------------------------------

def dedup(lookup, keys, name):
    dups = lookup.duplicated(keys, keep="first")
    if dups.any():
        log.warning("%s: %s duplicate key row(s) on %s — keeping the first", name, int(dups.sum()), keys)
    return lookup[~dups]


def upc_lookup(master_upc_project, id_col):
    """upc -> master_upc_project.id (as id_col)."""
    lk = master_upc_project[["upc", "id"]].rename(columns={"id": id_col})
    return dedup(lk.dropna(subset=["upc"]), ["upc"], "master_upc_project")


def survey_source_lookup(master_survey_system, id_col):
    """system_code -> master_survey_system.id (as id_col)."""
    lk = master_survey_system[["system_code", "id"]].rename(columns={"id": id_col})
    return dedup(lk.dropna(subset=["system_code"]), ["system_code"], "master_survey_system")


# survey_id: wfm_survey_schedule.id of the row with the same upc + survey_phase + survey_cycle and this current_status
SURVEY_ID_STATUS = "Survey Final Approved"
SURVEY_ID_KEYS = ["_upc", "_phase", "_cycle"]


def survey_id_placeholder(upc, phase, cycle):
    """'N_01002_01001_GJ_P1_C1_<12 hex>': same upc + phase + cycle -> same text (sha1 of 'upc|phase|cycle')."""
    upc, phase, cycle = (str(x or "").strip() for x in (upc, phase, cycle))
    digest = hashlib.sha1(f"{upc}|{phase}|{cycle}".encode("utf-8")).hexdigest()[:12]
    return f"{upc.replace('/', '_')}_P{phase}_C{cycle}_{digest}"


def fill_survey_id_placeholders(df, enabled):
    """Rows without survey_id (needs the _upc / _phase / _cycle keys) get survey_id_placeholder when enabled."""
    if not enabled or "survey_id" not in df.columns or df.empty:
        return df
    missing = df["survey_id"].isna() | (df["survey_id"].astype("string").str.strip() == "")
    if missing.any():
        df = df.copy()
        df["survey_id"] = df["survey_id"].astype(object)
        df.loc[missing, "survey_id"] = [survey_id_placeholder(u, p, c) for u, p, c in
                                        zip(df.loc[missing, "_upc"], df.loc[missing, "_phase"],
                                            df.loc[missing, "_cycle"])]
        log.warning("survey_id: %s rows without one got a placeholder (SURVEY_ID_PLACEHOLDER):\n%s", int(missing.sum()),
                    df.loc[missing, ["_upc", "_phase", "_cycle", "survey_id"]].drop_duplicates().to_string(index=False))
    return df


def survey_id_overrides(text=None):
    """SURVEY_ID_OVERRIDE (env, set by the WFM trigger for its survey): 'upc|phase|cycle=id' (several: ';') ->
    DataFrame _upc / _phase / _cycle / survey_id. Empty / unset -> empty DataFrame."""
    import os
    text = os.environ.get("SURVEY_ID_OVERRIDE", "") if text is None else text
    rows = []
    for part in (p.strip() for p in str(text).split(";")):
        key, _, sid = part.partition("=")
        bits = [b.strip() for b in key.split("|")]
        if len(bits) != 3 or not all(bits) or not sid.strip():
            if part:
                log.warning("SURVEY_ID_OVERRIDE: '%s' ignored (expected upc|phase|cycle=id)", part)
            continue
        rows.append({"_upc": bits[0], "_phase": bits[1], "_cycle": bits[2], "survey_id": sid.strip()})
    df = pd.DataFrame(rows, columns=SURVEY_ID_KEYS + ["survey_id"])
    if df.empty:
        return df
    df["_upc"] = upc_slash(df["_upc"].astype("string"))
    df["_phase"], df["_cycle"] = key_text(df["_phase"]), key_text(df["_cycle"])
    df["survey_id"] = df["survey_id"].astype("string")
    return df.drop_duplicates(SURVEY_ID_KEYS, keep="last").reset_index(drop=True)


def _apply_overrides(lookup):
    """The SURVEY_ID_OVERRIDE ids replace the lookup's id of the same upc + phase + cycle (or are added)."""
    over = survey_id_overrides()
    if over.empty:
        return lookup
    report = over.merge(lookup, on=SURVEY_ID_KEYS, how="left", suffixes=("", "_lookup"))
    for r in report.to_dict("records"):
        before = r["survey_id_lookup"] if isinstance(r["survey_id_lookup"], str) else "none (survey not in the DB copy)"
        log.info("survey_id for %s phase %s cycle %s: %s from SURVEY_ID_OVERRIDE (lookup: %s)",
                 r["_upc"], r["_phase"], r["_cycle"], r["survey_id"], before)
    keep = lookup.merge(over[SURVEY_ID_KEYS], on=SURVEY_ID_KEYS, how="left", indicator=True)["_merge"] == "left_only"
    return pd.concat([lookup[keep.to_numpy()], over], ignore_index=True)


def survey_id_lookup(wfm_survey_schedule):
    """_upc / _phase / _cycle -> survey_id; SURVEY_ID_OVERRIDE (env) first, then wfm_survey_schedule below."""
    return _apply_overrides(_schedule_lookup(wfm_survey_schedule))


_SURVEY_LABELS = {"_upc": "upc", "_phase": "survey_phase", "_cycle": "survey_cycle", "survey_id": "id"}


def _schedule_lookup(wfm_survey_schedule):
    """_upc / _phase / _cycle -> survey_id = wfm_survey_schedule.id, from the rows whose current_status is
    SURVEY_ID_STATUS ('Survey Final Approved', case / spaces ignored), matched on upc + survey_phase + survey_cycle.
    survey_data_map is not used. Repeated rows with the same id count once; several different ids for one
    upc + phase + cycle -> no survey_id for it (logged)."""
    keys = SURVEY_ID_KEYS
    wfm = wfm_survey_schedule
    status = wfm["current_status"].astype("string").str.strip().str.lower()
    approved = (status == SURVEY_ID_STATUS.lower()).fillna(False).astype(bool).to_numpy()
    wfm = wfm[approved]
    lk = pd.DataFrame({
        "_upc": upc_slash(wfm["upc"].astype("string").str.strip()),
        "_phase": key_text(wfm["survey_phase"]),
        "_cycle": key_text(wfm["survey_cycle"]),
        "survey_id": wfm["id"].astype("string").str.strip().replace("", pd.NA),
    }).dropna(subset=keys + ["survey_id"]).drop_duplicates()
    log.info("wfm_survey_schedule: %s / %s rows with current_status '%s' -> %s upc + phase + cycle with a survey_id",
             int(approved.sum()), len(wfm_survey_schedule), SURVEY_ID_STATUS, len(lk[keys].drop_duplicates()))
    n_ids = lk.groupby(keys)["survey_id"].transform("nunique")
    multi = lk[n_ids > 1]
    if len(multi):
        log.warning("wfm_survey_schedule: %s upc + phase + cycle with more than one '%s' id -> survey_id left "
                    "empty:\n%s", len(multi[keys].drop_duplicates()), SURVEY_ID_STATUS,
                    multi.rename(columns=_SURVEY_LABELS).to_string(index=False))
    return lk[n_ids == 1].reset_index(drop=True)


def left_join_ids(df, lookup, left_on, right_on, id_col):
    """Left join that keeps every row of df exactly once (many_to_one), adding only id_col."""
    keys = pd.DataFrame({r: df[l] for l, r in zip(left_on, right_on)}, index=df.index)
    merged = keys.merge(lookup, on=right_on, how="left", validate="many_to_one")
    if len(merged) != len(df):
        raise AssertionError(f"{id_col} join changed the row count")
    out = df.copy()
    out[id_col] = merged[id_col].to_numpy()
    return out


def log_match(df, id_col, key_cols):
    matched = int(df[id_col].notna().sum())
    log.info("%-17s matched: %s / %s rows", id_col, f"{matched:,}", f"{len(df):,}")
    missing = df.loc[df[id_col].isna(), key_cols].drop_duplicates()
    if len(missing):
        log.warning("%s not found for %s key(s) (rows kept with empty %s):\n%s",
                    id_col, len(missing), id_col, missing.to_string(index=False))
