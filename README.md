# RIS KPI (new silver logic) - processed surveys

> **Statuses from the DB:** Open / Closed per defect from `udm_defect_reference` + `dlm_defect_case` (pass 1a insert
> with Open, then pass 1b update with the DB case status), as before.
> **Rows without DB ids, one setting per id (`.env`):** `KEEP_ROWS_WITHOUT_UPC_ID=False` (`upc_id` gives the UPC
> lengths: UPCs not in `master_upc_project` are left out), `KEEP_ROWS_WITHOUT_DEFECT_TYPE_ID=True`,
> `KEEP_ROWS_WITHOUT_SURVEY_ID=True`, `KEEP_ROWS_WITHOUT_SURVEY_SOURCE_ID=True`: rows are created with the empty ids.
> Rows with empty ids cannot be pushed to columns that must not be NULL.
> **`survey_id` from `wfm_survey_schedule`:** the `id` of the row with the same `upc` + `survey_phase` + `survey_cycle`
> and `current_status` 'Survey Final Approved' (case / spaces ignored). `survey_data_map` is not read and
> `SURVEY_ID_FALLBACK` is gone (a value left in `.env` is only reported). Several approved ids for one survey: `survey_id`
> left empty (logged).
> **DB push (`db_push/push_to_db.py`):** a row is matched to the DB on its match columns, not on `id`. A matched row
> gets only its count / length / KPI columns and `updated_at` updated, and a new row is inserted with the listed
> columns only, with the DB's own `id` / `created_at` / `updated_at`. See `db_push/README.md`.
>
> **No `id` / `created_at` / `updated_at` in the output files:** `ris_view_data.csv` and `ris_trends_data.csv` don't
> have these columns (the push never writes them; the DB sets them). sync-db-ids is removed with them: there is
> nothing to copy any more.

Gold for the surveys already processed into silver, run by hand (no cron), **one survey at a time**:

1. List the surveys in `upc_to_run.csv` (`upc`, `phase`, `cycle`, `zone`; one survey or several).
2. `ris-kpi run`: for every survey, calculate the KPIs and save everything to the survey's own folder.
3. `python db_push/push_to_db.py`: dry run for the same surveys; check it.
4. `python db_push/push_to_db.py --dry-run false`: push them to the DB.

The logic is the gold of the WFM pipeline (`WFM_Workflow_New_Parent_Child_Logic`, `gold/` + `push_gold/`, commit
c409dc3), e.g. the status match per table (roughness / rutting parent on the silver `defect_id`, cracking / pothole /
ravelling on the silver `id`).

Builds the RIS KPI tables `ris_view_data` and `ris_trends_data` from the **new silver tables** and the DHMS database
tables (defect statuses, UPC / survey / defect type masters). Every input is read from S3 and every output is written
to S3. The KPI logic comes from `RIS_View_new_logic_modular` / `RIS_Trends_new_logic_modular`:

- **Silver input:** one folder per survey (`Zone=/Phase=/Cycle=/UPC=/`).
- **Intermediate table:** `intermediate_10m_data`, which needs no `master_chainage` and no reporting intervals.
- **No IRC values:**
  - `ris_view_data` has no IRC columns;
  - `ris_trends_data` keeps the IRC columns, with only the category filled (Good / Poor / Fair).
- **Trends thresholds:** taken from each silver row's `threshold_value`, so no `dlm_threshold_mapping` is needed.
- **Ravelling optional:** new-format surveys have no `master_ravelling`. When the survey has no such file, it is read as an empty table (warning in the log) instead of stopping the run (`config.OPTIONAL_SILVER_TABLES`).
- **Dropped surveys logged:** trends rows whose `pavement_type` is not in `KEEP_PAVEMENT_TYPES` are dropped, with a WARNING listing the surveys.

| Command | What it does, per survey | Writes |
|---|---|---|
| `ris-kpi run` | ris_view + ris_trends from scratch, then save | the survey's folder (every table), its log folder |
| `python db_push/push_to_db.py [--dry-run false]` | all the listed surveys in one push (one transaction) | the DB; `push_<time>.log` in every survey's log folder |

## Where the data lives (`s3://dhms-new-stgae/...`)

| | S3 location | Contents |
|---|---|---|
| in | `NSV/DHMS/DIC_Staging/Latest/` | DB tables from the DB export job: `dlm_defect_case`, `udm_defect_reference` (statuses), `master_upc_project`, `master_survey_system`, `wfm_survey_schedule`, `master_defect_type` (UPC filter, UPC lengths, DB id columns) |
| in | `DHMS/NSV/Silver/` | silver tables (parquet), one folder per survey: `Zone=/Phase=/Cycle=/UPC=/dlm_kpi_new/` |
| out | `DHMS/NSV/Gold/Processed_surveys/Zone=/Phase=/Cycle=/UPC=/` | one folder per survey, every output table (see below) |
| out | `DHMS/NSV/Gold/Processed_surveys/logs/<UPC>_P<phase>_C<cycle>_<zone>/` | one folder per survey, one log file per run (see [Run logs](#run-logs)) |

### Output folders

The same folder names as silver:

```
s3://dhms-new-stgae/DHMS/NSV/Gold/Processed_surveys/
├── Zone=A/Phase=1/Cycle=1/UPC=N_01001_03002_RJ/
│   ├── master_roughness_parent.csv      # the 5 silver status tables: silver rows +
│   ├── master_rutting_parent.csv        #   defect_reference_id, current_status, final_status
│   ├── master_cracking_as_per_ca.csv
│   ├── master_pothole.csv
│   ├── master_ravelling.csv
│   ├── intermediate_10m_data.csv
│   ├── ris_view_data.csv                # pushed to ris_view_kpi
│   └── ris_trends_data.csv              # pushed to ris_trends_kpi
└── logs/
    └── N_01001_03002_RJ_P1_C1_A/
        ├── run_2026-12-02_101530.log
        ├── push_dry-run_2026-12-02_103010.log
        └── push_2026-12-02_104500.log
```

- **Run again:** a survey is always calculated from scratch, in an empty temporary folder; its files then **replace**
  the files in its folder. Nothing of an earlier run is read. The push finds the rows already in the DB on their
  match columns (`db_push/README.md`), so it updates them instead of inserting them again.
- **A failed survey** (a step failed) saves nothing: its folder stays as it was. The next survey of the list still
  runs.

## Survey list (`upc_to_run.csv`)

```
upc,cycle,phase,zone
N/01001/03002/RJ,1,1,A
N/01001/03003/RJ,1,1,A
```

- **Columns:** `upc`, `phase`, `cycle`, `zone`, in any order, one row per silver survey folder. Every cell must be
  filled (one output folder and one log folder per survey).
- **UPC form:** `/` or `_`; phase / cycle `1` or `1.0`. Duplicate rows are dropped.
- **Other lists:** `ris-kpi run --upc-list other.csv`, `python db_push/push_to_db.py --upc-list other.csv`; one survey:
  `ris-kpi run --zone A --phase 1 --cycle 1 --upc N/01001/03002/RJ`.
- **Use the same list** for the run and the push: the push reads the folders of the listed surveys.

Silver files: every file named `<table>.csv`, `.parquet` or `.xlsx` in the survey's folder (any depth) belongs to
that table; per folder the `.parquet` is read when there is one (`common/silver.py`):

```
DHMS/NSV/Silver/Zone=B/Phase=1/Cycle=1/UPC=N_01002_01001_GJ/dlm_kpi_new/master_cracking_10m.parquet
```

Tables used:
- **Line defects:** `master_roughness_{parent,as_per_ca,child_10m}`, `master_rutting_{parent,as_per_ca,child_10m}`.
- **Cracking:** `master_cracking_{as_per_ca,10m}`.
- **Point defects:** `master_pothole`, `master_ravelling`.

**Reading the silver data:**
- **Text values:** every column is read as text.
- **Key columns:** upc is converted to the `/` form, phase and cycle to `2` (not `2.0`), and `detected_on` to yyyy-mm-dd. `Cement concrete` becomes `Cement Concrete`.
- **Missing files:** a survey with no file for a table is an error (except `master_ravelling`, see above, and
  `master_pothole` for the surveys in `no_pothole_surveys.csv`, below).

### Surveys without `master_pothole` (`no_pothole_surveys.csv`)

```
upc,phase,cycle,zone
N/05048/02002/UP,1,1,E
N/08035/01001/UP,1,1,E
```

- **Listed survey, no `master_pothole` file:** read as no rows (warning in the log). Its `ris_view_data` still has
  Pothole rows — one per pavement group of the survey's Cracking rows, open and close — with `total_defects_ca`,
  `affected_length_ca_m` and `affected_length_ca_km` = 0. `Total` sums the other defect types.
- **Any other survey without the file:** still stops with an error, so a Silver gap is never written as 0 by mistake.
- **Listed survey that has the file:** read normally.
- Same columns as `upc_to_run.csv`, every cell filled. Another file: `NO_POTHOLE_FILE` in `.env`.

### Surveys without cracking files (`no_cracking_surveys.csv`)

```
upc,phase,cycle,zone
N/09011/01001/RJ,2,1,B
```

- **Listed survey, no `master_cracking_as_per_ca` / `master_cracking_10m`:** read as no rows (warning in the log).
  `intermediate_10m_data` has no cracking flags (`cracking_final_flag` = 0). `ris_view_data` still has Cracking rows,
  one per pavement group of the survey's Pothole rows (Asphalt when it has none), open and close, with
  `total_defects_ca`, `affected_length_ca_m` and `affected_length_ca_km` = 0.
- **Any other survey without the files:** still stops with an error. Same columns and rules as
  `no_pothole_surveys.csv`. Another file: `NO_CRACKING_FILE` in `.env`.

### Surveys with an empty `pavement_type` (`empty_pavement_surveys.csv`)

`ris_trends` keeps only roughness / rutting rows with `pavement_type` Asphalt, Cement Concrete or Hybrid; a survey
whose silver `pavement_type` is empty would get no `ris_trends_data` rows.

```
upc,phase,cycle,zone
N/02017/03001/RJ,1,1,B
N/02004/15001/AP,1,2,D
```

- **Listed survey:** its rows with an empty `pavement_type` are kept (warning in the log) and its `ris_trends_data`
  rows are built as usual, with `pavement_type` empty (NULL in the DB). The push matches NULL to NULL.
- **Any other survey:** rows with an empty `pavement_type` are still dropped.
- Same columns and rules as `no_pothole_surveys.csv`. Another file: `EMPTY_PAVEMENT_FILE` in `.env`.

**Permissions.** AWS access comes from boto3's usual chain: the EC2 instance role, or `aws configure` locally. No credentials are stored in the repo. The role needs:
- **`DHMS/NSV/Silver/`:** `s3:GetObject` and **`s3:ListBucket`**, to find the survey's files.
- **`DHMS/NSV/Gold/Processed_surveys/`:** `s3:GetObject`, `s3:PutObject` (output files, logs).
- **`NSV/DHMS/DIC_Staging/Latest/`:** `s3:GetObject`.

## Running on the EC2 instance (SSM console)

Needs Python 3.9 or newer.

```bash
sudo su
cd ~
git clone <repo-url> ris_kpi_golden_survey_processed   # first time only
cd ~/ris_kpi_golden_survey_processed
git pull
python3 -m venv .venv                           # first time only
source .venv/bin/activate
pip install -e .
nano upc_to_run.csv                             # the surveys of this run
nohup ris-kpi run > run.out 2>&1 &              # every listed survey, one after the other
tail -f run.out                                 # follow it; Ctrl+C stops watching, not the run
```

The run ends with a summary (`OK` / `FAILED` per survey); exit code 1 means a survey failed. Then the push, for the
same list (see `db_push/README.md`):

```bash
python db_push/push_to_db.py                    # dry run: check the INSERT / UPDATE counts
python db_push/push_to_db.py --dry-run false    # write to the DB
```

### Run logs

One folder per survey, `logs/<UPC>_P<phase>_C<cycle>_<zone>/` in the repository root, one file per run of that survey.
A run of several surveys writes one file per survey, each with only that survey's lines.

| Command | Log file, e.g. in `logs/N_01001_03002_RJ_P1_C1_A/` |
|---|---|
| `ris-kpi run` | `run_2026-12-02_143005.log` |
| `python db_push/push_to_db.py` / `... --dry-run false` | `push_dry-run_<time>.log` / `push_<time>.log` (the same file in every listed survey's folder) |

- **S3 copy:** `s3://dhms-new-stgae/DHMS/NSV/Gold/Processed_surveys/logs/<same folder>/<same name>` (`LOG_S3_URI`), made when the survey ends, also when it failed. A failed copy is a warning only; the local file stays.
- **Time:** the server's clock (UTC on EC2).
- The log also shows on the screen; the first line of each survey names its log file.

## Settings (`.env`)

Run settings live in `.env` in the repository root.
- **Committed:** it holds the run settings and the `db_push` DB keys (`DB_HOST`, `DB_PASSWORD`, …). The DB keys are committed **empty**: fill them in on the server only and run `git update-index --skip-worktree .env` so they are never committed (see `db_push/README.md`).
- **Editing:** use `nano .env` on the server. No reinstall is needed.
- **Server edits and `git pull`:** if the repository's `.env` changed too, pull stops. Back up `.env`, run `git update-index --no-skip-worktree .env` and `git checkout -- .env`, pull, then put the DB values back and set skip-worktree again.
- **Defaults:** without `.env`, the defaults below apply.
- **Environment variables:** one with the same name wins over the `.env` value for that run.

| Setting | Default | Meaning |
|---|---|---|
| `RIS_KPI_STORAGE` | `s3` | `s3`: read and write S3 (EC2). `local`: `input_data/` and `output_data/` in the repository |
| `CONSIDER_UPC_LIST` | `True` | must stay `True`: the surveys of `UPC_LIST_FILE` |
| `UPC_LIST_FILE` | `upc_to_run.csv` | survey list (`upc`, `phase`, `cycle`, `zone`), relative to the repository root or absolute; read by `ris-kpi` and by `db_push` |
| `KEEP_ROWS_WITHOUT_UPC_ID` | `False` | rows with an empty `upc_id`. `True`: kept with it empty; UPCs not in `master_upc_project` are then not filtered out (empty UPC lengths). `False`: dropped, and those UPCs are left out |
| `KEEP_ROWS_WITHOUT_DEFECT_TYPE_ID` | `True` | `ris_view_data` rows with an empty `defect_type_id` (Total rows never have one and are never dropped for it). `True`: kept. `False`: dropped |
| `KEEP_ROWS_WITHOUT_SURVEY_ID` | `False` (`True` in `.env`) | rows with an empty `survey_id`. `True`: kept with it empty and pushed as NULL (see [Old surveys without a survey_id](#old-surveys-without-a-survey_id)). `False`: dropped |
| `KEEP_ROWS_WITHOUT_SURVEY_SOURCE_ID` | `False` (`True` in `.env`) | rows with an empty `survey_source_id`. `True`: kept with it empty. `False`: dropped |
| `S3_DB_TABLES_DIR` | the current DB export folder | input: DB tables (`dlm_defect_case`, `udm_defect_reference`, `master_upc_project`, `master_survey_system`, `wfm_survey_schedule`, `master_defect_type`) |
| `S3_SILVER_INPUT_DIR` | `s3://dhms-new-stgae/DHMS/NSV/Silver` | input: silver tables, `Zone=/Phase=/Cycle=/UPC=` folders |
| `S3_GOLD_OUTPUT_DIR` | `s3://dhms-new-stgae/DHMS/NSV/Gold/Processed_surveys` | output: one `Zone=/Phase=/Cycle=/UPC=` folder per survey; `db_push` reads the same folders |
| `LOG_DIR` | `logs` | folder of the run logs (one sub-folder per survey), relative to the repository root or absolute |
| `LOG_S3_URI` | `s3://dhms-new-stgae/DHMS/NSV/Gold/Processed_surveys/logs` | every log is copied to `<LOG_S3_URI>/<survey folder>/` (S3 runs only; empty = not copied) |
| `DB_HOST`, `DB_PORT`, `DB_NAME`, `DB_USER`, `DB_PASSWORD`, `DB_SCHEMA` | empty, `5432`, `public` | `db_push` credentials, filled in on the server only (see `db_push/README.md`) |

Each survey's log starts with the settings used, for example `Settings: .../.env | RIS_KPI_STORAGE=s3 | ...`.

## Commands

```bash
ris-kpi run                         # every survey of upc_to_run.csv: calculate, save
ris-kpi run --upc-list other.csv    # the surveys of another CSV (upc, phase, cycle, zone)
ris-kpi run --zone A --phase 1 --cycle 1 --upc N/01001/03002/RJ   # one survey (all four)
```

## Steps

| Step | Reads | Writes (the survey's folder) |
|---|---|---|
| `ris_view` 1. `silver-status` | the 5 status tables (silver), silver status of this run, `dlm_defect_case` / `udm_defect_reference` (UPDATE only) | `master_roughness_parent`, `master_rutting_parent`, `master_ravelling`, `master_pothole`, `master_cracking_as_per_ca` (+ status columns) |
| `ris_view` 2. `intermediate` | silver `*_as_per_ca` / `*_child_10m` / `master_cracking_10m`, silver status of this run (parent breach flags, statuses), `master_upc_project` | `intermediate_10m_data.csv` |
| `ris_view` 3. `view` | silver status of this run (counts), `intermediate_10m_data` of this run (lengths), `master_upc_project`, `master_survey_system`, `wfm_survey_schedule`, `master_defect_type` | `ris_view_data.csv` |
| `ris_trends` | silver `master_roughness_parent` / `master_rutting_parent`, `master_upc_project`, `master_survey_system`, `wfm_survey_schedule` | `ris_trends_data.csv` |

### 1. Silver status (`ris_view/status.py`)
- **Lookup:**
  1. Filter `udm_defect_reference` to the table's `defect_collection` (`RisView.STATUS_TABLES`).
  2. Match one silver column (`RisView.STATUS_KEY`) to `udm_defect_reference.defect_id`, within the same UPC:
     - `master_roughness_parent`, `master_rutting_parent`: the silver **`defect_id`** (empty for a non-breaching parent, so it stays `Open`).
     - `master_cracking_as_per_ca`, `master_pothole`, `master_ravelling`: the silver **`id`**.

     Only that column is matched, as it is (no other id form). The matched row's `id` becomes `defect_reference_id`.
  3. Match `defect_reference_id` to `dlm_defect_case.defect_reference_id`, which gives `current_status`.
- **`final_status`:** `Closed` for CLOSED / CANCELLED, else `Open`, including when there is no case or no reference.
- **Several references for one `defect_id`:** the first is used (logged). Duplicate `defect_reference_id`s in `dlm_defect_case` stop the run (`ValueError`).

### 2. `intermediate_10m_data` (`ris_view/intermediate_10m.py`)
- **Grain:** one row per survey + lane + 10 m segment.
- **Which 10 m rows:** `As per IRC` rows are dropped; `As per CA` and `As per CA & IRC` rows are kept.
- **Roughness / rutting:**
  - Each as_per_ca row gets its parent's breach flag (`parent_id`).
  - Each 10 m row gets the as_per_ca row it lies in (`merge_asof`, 10 m end ≤ CA end, by survey + parent_id + lane).
  - Its status is the parent's `final_status`.
- **Cracking:** each 10 m row gets its as_per_ca row (by survey + lane), and that row's status.
- **Flags:**
  - `<defect>_final_flag` = parent breach AND CA breach (roughness / rutting), or CA breach (cracking);
  - `final_flag` = any of the three.
- **`total_status`:** `Closed` when every flagged defect on the row is Closed, else `Open`.
- **`length_m`:** `end_chainage - start_chainage`.

### 3. `ris_view_data` (`ris_view/view_table.py`, `db_ids.py`)
One row per survey, defect type (plus `Total`), pavement group and status (`open` / `close`); every grain has both statuses.

| defect_type | `total_defects_ca`: breached rows (`breach_flag = 1`) of | `affected_length_ca_m`: sum of `length_m` where |
|---|---|---|
| Roughness | `master_roughness_parent` | `roughness_final_flag = 1`, by `roughness_status` |
| Rutting | `master_rutting_parent` | `rutting_final_flag = 1`, by `rutting_status` |
| Cracking | `master_cracking_as_per_ca` | `cracking_final_flag = 1`, by `cracking_status` |
| Pothole | `master_pothole` | 0 |
| Ravelling | `master_ravelling` | 0 |
| Total | sum of the above (same status) | `final_flag = 1`, by `total_status` |

- **Pavement type:** Cracking and Pothole are split into `Cement Concrete` / `Asphalt` (anything else counts as Asphalt). Other defect types and Total have an empty `pavement_type`.
  - For the counts, it comes from the counted silver row.
  - For cracking lengths, it comes from `intermediate_10m_data.pavement_type`.
- **`affected_length_ca_km`** = `affected_length_ca_m / 1000`.
- **UPC lengths:** `upc_length_km` / `upc_lane_length_km` come from `master_upc_project.length_km` / `lane_length_km`.
- **DB ids:**

  | Column | DB table | Join |
  |---|---|---|
  | `upc_id` | `master_upc_project` | upc → `id` |
  | `survey_source_id` | `master_survey_system` | source_system (`NSV`) = `system_code` → `id` |
  | `survey_id` | `wfm_survey_schedule` | upc + phase + cycle = `upc` + `survey_phase` + `survey_cycle`, `current_status` 'Survey Final Approved' → `id` |
  | `defect_type_id` | `master_defect_type` | survey_system + asset_type + defect_name (as before; Rutting `PAVEMENT`, else `Flexible Pavement`; `Total`: none) |

  Rows with an empty id are kept or dropped per id, logged either way: `KEEP_ROWS_WITHOUT_UPC_ID`, `KEEP_ROWS_WITHOUT_DEFECT_TYPE_ID`, `KEEP_ROWS_WITHOUT_SURVEY_ID`, `KEEP_ROWS_WITHOUT_SURVEY_SOURCE_ID` in `.env` (`True` = kept with the id empty, `False` = dropped; `src/ris_kpi/common/id_rules.py`), for ris_view_data and ris_trends_data.
- **Columns:**
  `survey_source_id, upc, upc_id, phase, cycle, defect_detected_on, survey_id, defect_type, defect_type_id, pavement_type, status, upc_length_km, upc_lane_length_km, total_defects_ca, affected_length_ca_m, affected_length_ca_km` (no `id` / `created_at` / `updated_at`: the DB sets them).

### `ris_trends_data` (`ris_trends/`)
- **Grain:** upc, source_system, detected_on, phase, cycle, zone, pavement_type. Each grain gives 3 rows.
- **Averages:** `roughness_average_mm_km` / `average_rutting_depth_mm` are the mean `metric_value` of the `As per CA` rows, rounded half-up to 4 decimals.
- **`pci_value`:** the mean `pci` (`RisTrends.PCI_TABLE`) per upc, phase, cycle, pavement_type and detected_on.
- **CA columns, one row each:**

  | Row | `<defect>_ca_category` | `<defect>_ca_threshold` | `lane_length_<defect>_ca` (m) |
  |---|---|---|---|
  | 1 | Good | `(<= <threshold_value> mm/km)`, or `mm` for rutting | sum of segment lengths with `metric_value <= threshold_value` |
  | 2 | Poor | `(> <threshold_value> mm/km)` / `mm` | sum with `metric_value > threshold_value` |
  | 3 | empty | empty | empty |

- **IRC columns:** `<defect>_irc_category` is Good / Poor / Fair. `<defect>_irc_threshold` and `lane_length_<defect>_irc` are empty.
- **DB ids:** `upc_id`, `survey_source_id`, `survey_id` as above. Rows without one of them are kept or dropped per `KEEP_ROWS_WITHOUT_<ID>`.
- **Columns:** `upc, upc_id, phase, cycle, pavement_type, survey_id, survey_source_id, defect_detected_on, pci_value, roughness_average_mm_km, average_rutting_depth_mm`, then the CA / IRC category, threshold and lane length columns of roughness and rutting (`zone` / `source_system` are not written; no `id` / `created_at` / `updated_at`).

## One survey run (scenario 1)

The RIS view was written for incremental runs (insert new surveys, update existing ones). Here every survey starts in
an empty folder, so it is always **scenario 1** (`ris_view/pipeline.py`):

1. **INSERT:** silver status every row `Open` (no DB lookup), `intermediate_10m_data`, `ris_view_data` rows.
2. **UPDATE:** the statuses from `udm_defect_reference` / `dlm_defect_case` are put on the rows just written; the
   counts / affected lengths of `ris_view_data` follow.

| Table | Row key of the UPDATE | Updated columns |
|---|---|---|
| silver status | `id` + `upc` + `phase` + `cycle` + `detected_on` | `defect_reference_id`, `current_status`, `final_status`, only on rows with a DB case |
| `intermediate_10m_data` | `upc` + `zone` + `phase` + `cycle` + `source_system` + `defect_detected_on` + `lane` + `start_chainage` + `end_chainage` | `roughness_status`, `rutting_status`, `cracking_status`, `total_status` |
| `ris_view_data` | `survey_id` + `survey_source_id` + `upc_id` + `defect_type` + `pavement_type` + `status` | `total_defects_ca`, `affected_length_ca_m`, `affected_length_ca_km` |

`ris_trends_data` is calculated for the survey (`ris_trends/`) and written whole.

## Old surveys without a survey_id

With `KEEP_ROWS_WITHOUT_SURVEY_ID=True`:
- `ris-kpi run` keeps the rows of a survey with no 'Survey Final Approved' row in `wfm_survey_schedule`, with `survey_id` empty. Rows without `upc_id` / `survey_source_id` follow their own settings.
- The push writes the empty `survey_id` as NULL. A dummy id is not possible: in the DB `survey_id` is a `uuid` with a foreign key to `wfm_survey_schedule`.
- The push matches an empty `survey_id` with the DB's NULL, so after the first push these rows are found again on the other match columns and later pushes update them.

The DB push (`db_push/`, see its README) reads the survey folders of the list and inserts / updates only the listed columns.

## Local runs

Set `RIS_KPI_STORAGE=local` to use folders in the repository instead of S3:
- **Inputs:**
  - `input_data/silver_data/`: the same survey-folder layout as on S3;
  - `input_data/raw_db_tables/`: flat `<table>.csv`, or `<table>/<YYYY>/<MM>/<DD>/<table>.csv` snapshots.
- **Output:** `output_data/Processed_surveys/Zone=/Phase=/Cycle=/UPC=/`.

Unit tests (`pytest`) use an in-memory S3 stand-in and need no AWS access.

## Layout

```
├── pyproject.toml              # dependencies, `ris-kpi` command, pytest settings
├── upc_to_run.csv              # the surveys of the next run / push
├── src/ris_kpi/
│   ├── cli.py, pipelines.py    # ris-kpi command (one survey at a time), run_full (ris_view -> ris_trends)
│   ├── config.py               # all settings (S3 locations at the top)
│   ├── common/                 # surveys.py (one survey: folders, run, save), silver.py (survey list, silver files),
│   │                           # storage.py (<folder>/<table>.csv), run_log.py (log per survey), io.py, s3.py,
│   │                           # db_tables.py, db_ids.py, keys.py, logging.py
│   ├── ris_view/
│   │   ├── pipeline.py         # scenario 1 / 2, runs the three steps (INSERT / UPDATE)
│   │   ├── incremental.py      # INSERT / UPDATE of a saved table
│   │   ├── silver_status.py    # step 1   <- status.py
│   │   ├── intermediate.py     # step 2   <- intermediate_10m.py
│   │   ├── view.py             # step 3   <- view_table.py, db_ids.py, project_master.py
│   │   └── loaders.py
│   └── ris_trends/             # pipeline.py, loaders.py, kpi_metrics.py, categories.py, db_ids.py, append.py, spark.py
├── db_push/                    # standalone DB push of the listed surveys (dry run / live)
├── logs/                       # run logs, one folder per survey (not in git; copied to S3)
└── tests/
```
