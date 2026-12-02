# db_push: RIS KPI tables -> DB

A standalone script, not part of the `ris-kpi` pipeline. It pushes the gold tables of the surveys listed in
`upc_to_run.csv` (the same list `ris-kpi run` used; `UPC_LIST_FILE` in `.env`, or `--upc-list other.csv`) into
Postgres:

| Source (S3), per listed survey | DB table | Not pushed |
|---|---|---|
| `s3://dhms-new-stgae/DHMS/NSV/Gold/Processed_surveys/Zone=A/Phase=1/Cycle=1/UPC=N_01001_03002_RJ/ris_view_data.csv` | `ris_view_kpi` | — |
| `.../Zone=A/Phase=1/Cycle=1/UPC=N_01001_03002_RJ/ris_trends_data.csv` | `ris_trends_kpi` | `phase`, `cycle` |

- **One push for the whole list:** the files of all the listed surveys are stacked into one table each and written in
  one transaction. The output shows the rows read per survey.
- **A missing file** (a listed survey not run yet, or its run failed) stops the push before the DB is touched. Run
  `ris-kpi run` for it, or take it out of the list.

Rows are matched on `id`:
- **`id` already in the DB:** UPDATE every pushed column except `id` and `created_at`.
- **`id` not in the DB:** INSERT the whole row.

Every value is pushed as it is in the CSV, including `created_at` / `updated_at`. `ris-kpi run` already took the DB
`id` / `created_at` of rows already in the DB (sync-db-ids), so they are UPDATEd rather than inserted a second time.

Only columns that exist in both the CSV and the DB table are pushed. The others are skipped and listed in the output.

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
```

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
