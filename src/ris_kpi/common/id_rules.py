"""Rows of ris_view_data / ris_trends_data with an empty DB id: kept or dropped, one .env setting per id.

    id                setting (.env)                        ris_view_data   ris_trends_data
    upc_id            KEEP_ROWS_WITHOUT_UPC_ID              yes             yes
    defect_type_id    KEEP_ROWS_WITHOUT_DEFECT_TYPE_ID      yes             - (no such column)
    survey_id         KEEP_ROWS_WITHOUT_SURVEY_ID           yes             yes
    survey_source_id  KEEP_ROWS_WITHOUT_SURVEY_SOURCE_ID    yes             yes

True = the row is kept with the id empty (pushed as NULL), False = the row is dropped. Logged either way, per id.
Total rows of ris_view_data never have a defect_type_id: they are never dropped for it.
KEEP_ROWS_WITHOUT_UPC_ID also switches the master_upc_project UPC filter (config.RisView / RisTrends
FILTER_BY_PROJECT_MASTER = not KEEP_ROWS_WITHOUT_UPC_ID): a UPC that is not in master_upc_project is only kept when
rows without upc_id are kept (its upc_length_km / upc_lane_length_km are then empty).
"""
import logging

import pandas as pd

from ris_kpi import config

log = logging.getLogger(__name__)

ID_SETTINGS = {
    "upc_id": "KEEP_ROWS_WITHOUT_UPC_ID",
    "defect_type_id": "KEEP_ROWS_WITHOUT_DEFECT_TYPE_ID",
    "survey_id": "KEEP_ROWS_WITHOUT_SURVEY_ID",
    "survey_source_id": "KEEP_ROWS_WITHOUT_SURVEY_SOURCE_ID",
}


def keep_settings():
    """{id column: True (keep rows without it) / False (drop them)} from config (.env), read at call time."""
    return {col: bool(getattr(config, name)) for col, name in ID_SETTINGS.items()}


def drop_rows_without_ids(df, survey_cols, keep=None):
    """df without the rows that have an empty id whose setting is False. keep: {id column: bool} overriding the
    settings (tests). Columns that df does not have are skipped (ris_trends_data has no defect_type_id)."""
    keep = {**keep_settings(), **(keep or {})}
    drop = pd.Series(False, index=df.index)
    for col, name in ID_SETTINGS.items():
        if col not in df.columns:
            continue
        missing = df[col].isna()
        detail = []
        if col == "defect_type_id" and "defect_type" in df.columns:
            missing &= ~df["defect_type"].eq("Total").fillna(False).astype(bool)   # Total rows have none
            detail = [c for c in ("defect_type", "pavement_type") if c in df.columns]
        if not missing.any():
            continue
        cols = [c for c in survey_cols if c in df.columns] + detail
        log.warning("%s %s / %s rows with an empty %s (%s=%s):\n%s", "Kept" if keep[col] else "Dropped",
                    int(missing.sum()), len(df), col, name, keep[col],
                    df.loc[missing, cols].drop_duplicates().to_string(index=False))
        if not keep[col]:
            drop |= missing
    return df[~drop.to_numpy()].reset_index(drop=True)
