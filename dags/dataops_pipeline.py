"""Two DAGs, read by Airflow from the repo's main branch through GitDagBundle.

dataops_cd_trigger  every minute: "has the commit on main already been run?" If not, start it.
dataops_pipeline    deploy the code to spark_client, clean and load the data, check the result.

Both live in this one file on purpose: Airflow moves them to a new commit together, so the trigger
can never start the pipeline of an older commit than the one it names.
"""
import datetime as dt

from airflow.providers.common.sql.operators.sql import SQLTableCheckOperator
from airflow.providers.ssh.operators.ssh import SSHOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import DAG

START = dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)

with DAG(
    dag_id="dataops_pipeline",
    description="Bronze CSV to PostgreSQL traindb.public.clean_data_transactions",
    schedule=None,  # started by dataops_cd_trigger, or by hand
    start_date=START,
    catchup=False,
    max_active_runs=1,  # full loads must not overlap
    default_args={"retries": 2, "retry_delay": dt.timedelta(seconds=30)},
    tags=["dataops"],
    doc_md=__doc__,
):
    deploy_app = SSHOperator(
        task_id="deploy_app",
        ssh_conn_id="spark_client_ssh",
        command="ssh/deploy_app.sh",
        cmd_timeout=600,
    )
    clean_and_load = SSHOperator(
        task_id="clean_and_load",
        ssh_conn_id="spark_client_ssh",
        command="ssh/run_cleaning.sh",
        cmd_timeout=600,
    )
    check_quality = SQLTableCheckOperator(
        task_id="check_quality",
        conn_id="traindb",
        table="public.clean_data_transactions",
        checks={
            "has_rows": {"check_statement": "COUNT(*) > 0"},
            "no_duplicate_rows": {
                "check_statement": "COUNT(*) = COUNT(DISTINCT (store_id, product_id, date))"
            },
            "locations_are_clean": {
                "check_statement": "BOOL_AND(store_location ~ '^[A-Za-z]+( [A-Za-z]+)*$')"
            },
            "product_ids_have_8_digits": {
                "check_statement": "MIN(product_id) >= 10000000 AND MAX(product_id) <= 99999999"
            },
            "one_location_per_store": {
                "check_statement": "COUNT(DISTINCT store_id) = COUNT(DISTINCT (store_id, store_location))"
            },
            "prices_add_up": {"check_statement": "MAX(ABS(mrp - discount - sp)) <= 0.01"},
        },
    )
    deploy_app >> clean_and_load >> check_quality

with DAG(
    dag_id="dataops_cd_trigger",
    description="Starts dataops_pipeline once for every new commit on main",
    schedule="* * * * *",
    start_date=START,
    catchup=False,
    max_active_runs=1,
    tags=["dataops", "cd"],
    doc_md=__doc__,
):
    # GitDagBundle pins every run to the commit it was read from. Using that commit as the run ID
    # makes the trigger idempotent: a commit that has already run is skipped.
    TriggerDagRunOperator(
        task_id="trigger_new_commit",
        trigger_dag_id="dataops_pipeline",
        trigger_run_id="main__{{ ti.bundle_instance.version }}",
        skip_when_already_exists=True,
    )
