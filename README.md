# dataops-airflow-pipeline

Cleans a dirty store-transactions file from object storage and loads it into PostgreSQL. Every merge
to `main` is deployed and run by Airflow, with no manual copying and no webhook.

| | |
|---|---|
| Source | RustFS, `s3://dataops-bronze/raw/dirty_store_transactions.csv` (37,853 rows) |
| Target | PostgreSQL, `traindb.public.clean_data_transactions` (5,941 rows, full load) |
| Processing | pandas, run in the `spark_client` container through Airflow's `SSHOperator` |
| CI/CD | Git, Airflow 3.4 `GitDagBundle` on `main`, and a trigger DAG |

## Architecture

```mermaid
flowchart LR
    dev[dev branch] -->|reviewed pull request| main[main branch on GitHub]
    main -->|GitDagBundle, every 30 s| af[Airflow]
    af -->|every minute: new commit?| trg[dataops_cd_trigger]
    trg -->|run ID main__SHA| pipe[dataops_pipeline]
    pipe -->|SSH 1: deploy_app| sc[spark_client]
    main -->|git fetch and checkout SHA| sc
    pipe -->|SSH 2: clean_and_load| sc
    raw[(RustFS dataops-bronze)] --> sc
    sc --> pg[(PostgreSQL traindb)]
    pipe -->|3: check_quality| pg
```

1. `GitDagBundle` is Airflow's only DAG source. It reads `dags/` from `main`, and no DAG folder is mounted.
2. `dataops_cd_trigger` runs every minute. Airflow pins each run to the commit its DAG was read from, and
   the trigger starts `dataops_pipeline` with the run ID `main__<commit SHA>`. A run ID can exist only
   once, so each commit runs exactly once. Nothing has to reach this machine from the internet.
3. `dataops_pipeline` has three tasks:
   - `deploy_app` fetches the repo on `spark_client`, checks out that same commit and installs
     `app/requirements.txt`. DAG and application are therefore always the same version.
   - `clean_and_load` runs `app/clean_transactions.py`.
   - `check_quality` tests the loaded table with SQL.

If two merges land within the same minute, only the newer commit runs. Because it is a full load of the
latest code, the result is the same.

## Repository

| Path | Content |
|---|---|
| `dags/dataops_pipeline.py` | Both DAGs |
| `dags/ssh/` | The commands that `SSHOperator` runs on `spark_client` |
| `app/clean_transactions.py` | The cleaning and loading job |
| `tests/` | Unit tests for the cleaning rules |
| `scripts/upload_raw.py` | Downloads the dataset and uploads it to the bronze bucket |
| `scripts/quality_report.sql` | Quality report on the loaded table |
| `docs/` | Logs, reports and screenshots of real runs |
| `compose.yaml`, `docker/` | Airflow, PostgreSQL, `spark_client`, and an optional RustFS |
| `.env.example` | Every setting. The real `.env` is git-ignored |

## Setup

You need Docker with about 2 GB of free memory.

```bash
git clone https://github.com/brkcnusta/dataops-airflow-pipeline.git
cd dataops-airflow-pipeline
cp .env.example .env              # then replace every CHANGE_ME
docker compose --profile rustfs up -d --build
docker compose run --rm upload-raw
```

Leave out `--profile rustfs` if a RustFS already listens on port 9000, and put its keys in `.env`.
The first pipeline run may start before the file is uploaded; it retries after 30 seconds.

- Airflow: http://localhost:8080, with the admin user from `.env`
- PostgreSQL: `localhost:5435`, database `traindb`

To deploy from your own fork, change `REPO_URL` in `.env`.

## Working on it

1. Commit to `dev`, push, and open a pull request to `main`.
2. Review and merge it. `main` only accepts changes through pull requests.
3. Within about two minutes Airflow shows a new `main__<SHA>` run of `dataops_pipeline`.

A commit whose run failed is not started again by the trigger. Clear the failed task in Airflow, or
merge a fix. Run the unit tests with:

```bash
pip install -r app/requirements.txt pytest
pytest
```

## What was wrong with the data

| Problem | Found | Rule |
|---|---|---|
| Duplicate rows | 31,912 | Removed after cleaning, so `Miami` and `Miami*` would count as equal |
| Stray last character in `STORE_LOCATION` (`New York(`, `Miami `) | 18,612 | Keep letters and single spaces |
| Stray last character in `PRODUCT_ID` (`72619323C`, `52503356^`) | 18,552 | Keep the 8 digits, store as a number |
| Prices as text (`$29.14`) | all rows | Remove `$`, store as `numeric(10,2)` |
| Dates as text | all rows | Store as `date` |
| Missing values | 0 | See below |

**Why the letter in `PRODUCT_ID` is noise.** The suffixes are spread fairly evenly over 32 neighbouring
characters, `A` to `Z` and then ``[ \ ] ^ _ ` ``. That is what a random ASCII character (65 to 96) looks
like, not a product code. No 8-digit ID occurs with two different suffixes, so removing them merges nothing.

**Missing values.** This file has none, but the next one may, so the job handles them:

- A missing location is taken from other rows of the same store.
- One missing amount out of `mrp`, `discount` and `sp` is calculated from the other two (`sp = mrp - discount`).
- A category or location that cannot be recovered becomes `Unknown`.
- A row still lacking its store, product, date or an amount is rejected and counted in the log.

**Safety.** Rows with negative or inconsistent prices are rejected. If more than 10% of the rows are
rejected, the job stops and the previous table stays. The load replaces the table in one transaction, so
running it again gives the same rows and readers never see a half-loaded table.

**Left as it is.** 68 product IDs appear under more than one category in different stores. The file does not
say which category is right, so they are not changed.

## Evidence

Recorded on 17 December 2026, when [pull request 1](https://github.com/brkcnusta/dataops-airflow-pipeline/pull/1)
was merged. Times are UTC in the files and UTC+3 in the screenshots.

| Step | Result | Proof |
|---|---|---|
| Merge to `main` | 07:56:28, commit `21e8315` | [PR screenshot](docs/screenshots/04_pull_request.png) |
| Airflow starts the pipeline by itself | 07:56:38, run `main__21e8315…`, finished in 17 s | [Run screenshot](docs/screenshots/02_pipeline_run.png) |
| The same commit is not started again | The next trigger runs were skipped | [Trigger screenshot](docs/screenshots/03_cd_trigger.png) |
| Deploy, clean, load, check | 37,853 read, 31,912 duplicates removed, 5,941 loaded, 6 of 6 checks passed | [Task logs](docs/evidence/01_pipeline_run_after_merge.log) |
| Quality of the loaded table | No duplicate keys, nulls, dirty locations, bad IDs or wrong prices | [Report](docs/evidence/02_quality_after_merge.txt) |
| Second run | Same 5,941 rows, same content fingerprint | [Report](docs/evidence/03_quality_after_rerun.txt), [run list](docs/evidence/04_dag_runs.txt) |

The reports come from `scripts/quality_report.sql`:

```bash
docker compose exec -T postgres psql -U airflow -d traindb < scripts/quality_report.sql
```

![The pipeline run that the merge started](docs/screenshots/02_pipeline_run.png)
