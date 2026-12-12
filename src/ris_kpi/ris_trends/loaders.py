"""Silver tables for the RIS trends: master_roughness_parent / master_rutting_parent from every UPC folder
(common/silver.py), filtered to KEEP_UPCS and KEEP_PAVEMENT_TYPES; master_upc_project UPC filter."""
import logging
from pathlib import Path

import pandas as pd

from ris_kpi import config
from ris_kpi.common.silver import empty_pavement_scopes, load_silver

log = logging.getLogger(__name__)


def empty_pavement_kept(df, name):
    """Rows with an empty pavement_type of the surveys listed in config.EMPTY_PAVEMENT_FILE (upc + phase + cycle)."""
    listed = {(s["UPC"], s["Phase"], s["Cycle"]) for s in empty_pavement_scopes()}
    empty = df["pavement_type"].astype("string").str.strip().replace("", pd.NA).isna()
    if not listed or not empty.any():
        return pd.Series(False, index=df.index)
    survey = pd.Series(list(zip(df["upc"], df["phase"], df["cycle"])), index=df.index)
    mask = (empty & survey.isin(listed)).astype(bool)
    if mask.any():
        log.warning("%s: %s rows with an empty pavement_type kept (surveys listed in %s; pavement_type stays empty):\n%s",
                    name, f"{int(mask.sum()):,}", Path(config.EMPTY_PAVEMENT_FILE).name,
                    df[mask].groupby(["upc", "phase", "cycle"]).size().rename("rows").reset_index()
                    .to_string(index=False))
    return mask


def load_parent(input_dir, name, keep_upcs, keep_pavement_types):
    df = load_silver(input_dir, name, keep_upcs=keep_upcs)
    keep = df["pavement_type"].isin(keep_pavement_types).fillna(False).astype(bool) | empty_pavement_kept(df, name)
    if (~keep).any():
        dropped = df[~keep].assign(pavement_type=df.loc[~keep, "pavement_type"].fillna("(empty)"))
        log.warning("%s: %s rows dropped, pavement_type not in %s — these surveys get no ris_trends rows:\n%s",
                    name, f"{int((~keep).sum()):,}", keep_pavement_types,
                    dropped.groupby(["upc", "phase", "cycle", "pavement_type"], dropna=False).size()
                    .rename("rows").reset_index().to_string(index=False))
    kept = df[keep].reset_index(drop=True)
    log.info("%s: %s of %s rows kept (pavement_type in %s) | threshold_name %s", name, f"{len(kept):,}",
             f"{len(df):,}", keep_pavement_types, kept["threshold_name"].value_counts(dropna=False).to_dict())
    return kept


def filter_project_upcs(tables, master_upc_project, enabled):
    """Rows of UPCs in master_upc_project only (every table), when enabled."""
    if not enabled:
        log.warning("RisTrends.FILTER_BY_PROJECT_MASTER = False (ris_kpi/config.py): UPCs are NOT filtered against "
                    "master_upc_project")
        return tables
    from ris_kpi.common.keys import upc_slash
    valid = set(upc_slash(master_upc_project["upc"].dropna().astype(str).str.strip()))
    out = {}
    for name, df in tables.items():
        keep = df["upc"].isin(valid).fillna(False).astype(bool)
        if (~keep).any():
            log.info("%s: dropped %s rows of UPC(s) not in master_upc_project: %s", name, int((~keep).sum()),
                     sorted(df.loc[~keep, "upc"].dropna().unique()))
        out[name] = df[keep].reset_index(drop=True)
    return out
