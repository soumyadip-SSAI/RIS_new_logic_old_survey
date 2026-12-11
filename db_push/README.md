# db_push: RIS KPI tables -> DB

A standalone script, not part of the `ris-kpi` pipeline. It pushes the gold tables of the surveys listed in
`upc_to_run.csv` (the same list `ris-kpi run` used; `UPC_LIST_FILE` in `.env`, or `--upc-list other.csv`) into
Postgres:

| Source (S3), per listed survey | DB table |
|---|---|
| `s3://dhms-new-stgae/DHMS/NSV/Gold/Processed_surveys/Zone=A/Phase=1/Cycle=1/UPC=N_01001_03002_RJ/ris_view_data.csv` | `ris_view_kpi` |
| `.../Zone=A/Phase=1/Cycle=1/UPC=N_01001_03002_RJ/ris_trends_data.csv` | `ris_trends_kpi` |

- **One push for the whole list:** the files of all the listed surveys are stacked into one table each and written in
  one transaction. The output shows the rows read per survey.
- **A missing file** (a listed survey not run yet, or its run failed) stops the push before the DB is touched. Run
  `ris-kpi run` for it, or take it out of the list.

### Insert or update

A CSV row is the **same DB row** when all its match columns are equal. Values are compared after the cast to the DB
type (`1.0` = `1`), and an empty value matches NULL. `id` is not used: the DB keeps its own.

| | `ris_view_kpi` | `ris_trends_kpi` |
|---|---|---|
| **Match columns** | `survey_source_id`, `upc`, `upc_id`, `phase`, `cycle`, `defect_detected_on`, `survey_id`, `defect_type`, `defect_type_id`, `status`, `upc_length_km`, `upc_lane_length_km` | `upc`, `upc_id`, `pavement_type`, `survey_id`, `survey_source_id`, `defect_detected_on`, `roughness_ca_category`, `roughness_ca_threshold`, `roughness_irc_category`, `rutting_ca_category`, `rutting_ca_threshold`, `rutting_irc_category` |
| **UPDATE** (matched row, only when a value differs) | `total_defects_ca`, `affected_length_ca_m`, `affected_length_ca_km` + `updated_at` = now() | `pci_value`, `roughness_average_mm_km`, `average_rutting_depth_mm`, `lane_length_roughness_ca`, `lane_length_rutting_ca` + `updated_at` = now() |
| **INSERT** (no matching row) | the match columns + `total_defects_ca`, `affected_length_ca_m`, `affected_length_ca_km` | `upc`, `upc_id`, `pavement_type`, `survey_id`, `survey_source_id`, `pci_value`, `roughness_average_mm_km`, `average_rutting_depth_mm`, `defect_detected_on`, the 4 category, 4 threshold and 4 lane_length columns of roughness / rutting CA / IRC |

- **Not inserted:** `id`, `created_at`, `updated_at` and every other DB column (e.g. `pavement_type` of `ris_view_kpi`,
  `phase` / `cycle` of `ris_trends_kpi`) take the DB default, else NULL. The dry run lists them.
- **Rows already the same** are not touched (`updated_at` unchanged).
- **Duplicates stop the push:** two CSV rows with the same match columns, or a CSV row that matches several DB rows.

## Setup (once)

```bash
source .venv/bin/activate            # the project venv
pip install -r db_push/requirements.txt
nano .env                            # repository root .env: fill in DB_HOST, DB_NAME, DB_USER, DB_PASSWORD
git update-index --skip-worktree .env   # git ignores the filled-in values: they are never committed
```

The keys are committed in the root `.env` with **empty values**. Fill them in on the server only. Two things keep them out of git:
- **`--skip-worktree`:** with it set, `git status` and `git commit -a` don't pick up the change.
- **Undo before pulling a new `.env`:** `git update-index --no-skip-worktree .env`.

Instead of the file, you can also export `DB_HOST` and the other keys as environment variables. They win over `.env`.

## Run

```bash
python db_push/push_to_db.py                     # DRY RUN (default): nothing is written
python db_push/push_to_db.py --dry-run false     # insert / update in the DB
python db_push/push_to_db.py --upc-list other.csv   # the surveys of another list
python db_push/push_to_db.py --only ris_view     # one table (ris_view / ris_trends)
python db_push/push_to_db.py --view-csv a.csv --trends-csv b.csv   # local CSVs instead of the survey folders
python db_push/push_to_db.py --update-lane-length   # corrected master lane length (see below)
```

**Corrected lane length (`--update-lane-length`).** `upc_lane_length_km` is a match column of `ris_view_kpi`, so after
`lane_length_km` of a UPC is corrected in `master_upc_project`, a re-run survey's rows no longer match the rows already
in the DB and a normal push would INSERT them a second time. With this option, `ris_view_kpi` rows are matched without
`upc_lane_length_km` and it is UPDATED instead (the dry run lists the changed cells, old and new value). It applies to
every survey of the list: list only the re-run surveys. `ris_trends_kpi` is not affected (its lane lengths come from the
silver chainages, not from the master).

**Log.** Everything printed also goes to `push_dry-run_<time>.log` / `push_<time>.log`, the same file in the log
folder of every listed survey: `logs/N_01001_03002_RJ_P1_C1_A/` in the repository, copied to
`s3://dhms-new-stgae/DHMS/NSV/Gold/Processed_surveys/logs/N_01001_03002_RJ_P1_C1_A/`.

You can also change the default with `DRY_RUN = True` at the top of `push_to_db.py`.

**Dry run.** It only reads (SELECT) and checks everything the DB would check on the real write:
- every value cast to its column type;
- NOT NULL columns;
- foreign keys (`survey_id`, `upc_id`, ...).

Then it prints the plan and saves it to `db_push/dry_run_output/`:
- **`<table>_insert.csv`:** the rows that would be inserted.
- **`<table>_update_changes.csv`:** one line per changed cell (`id, column, db_value, new_value`). Values are compared in the DB after the cast, so `1.0` and `1` count as the same.

If a check fails (lines starting with `!!`), the run exits with code 1. A live run then writes nothing.

**Live run (`--dry-run false`).** It runs the same checks, then writes both tables in **one transaction**. If any statement fails, everything is rolled back and the DB is left unchanged.

The EC2 role needs `s3:GetObject` and `s3:PutObject` (logs) on `DHMS/NSV/Gold/Processed_surveys/`, and the instance needs network access to the RDS host on port 5432.
