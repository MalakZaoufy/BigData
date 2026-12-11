"""DAG Airflow de gouvernance & rétention RGPD (Membre 3).

Orchestre la purge périodique des données expirées de la couche Bronze (`src/governance/retention_cleanup.py`)
conformément au principe de limitation de la conservation (RGPD Art. 5(1)(e)), puis enregistre un
événement de suivi dans `analytics_db.serving.pipeline_alerts` (niveau INFO, sans PII).
"""
import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

from cryptosentinel_pipeline_dag import SPARK_POOL, alert_on_task_failure, build_spark_exec_cmd

logger = logging.getLogger(__name__)


def record_retention_completion(**context):
    """Enregistre la trace de fin d'exécution du DAG RGPD dans Postgres (sans PII)."""
    params = context.get("params") or {}
    run_id = context.get("run_id", "unknown_run")
    msg = "Purge RGPD Bronze terminée (retention_days=%s, vacuum_hours=%s, dry_run=%s)" % (
        params.get("retention_days", 90),
        params.get("vacuum_hours", 168),
        params.get("dry_run", False),
    )
    logger.info("[RGPD-RETENTION] %s", msg)
    hook = PostgresHook(postgres_conn_id="postgres_analytics")
    conn = hook.get_conn()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("CREATE SCHEMA IF NOT EXISTS serving")
                cur.execute(
                    """
                    CREATE TABLE IF NOT EXISTS serving.pipeline_alerts (
                        alert_ts_utc TIMESTAMP NOT NULL DEFAULT (now() AT TIME ZONE 'utc'),
                        severity     TEXT      NOT NULL,
                        dag_id       TEXT      NOT NULL,
                        task_id      TEXT      NOT NULL,
                        run_id       TEXT      NOT NULL,
                        message      TEXT      NOT NULL
                    )
                    """
                )
                cur.execute(
                    "INSERT INTO serving.pipeline_alerts (severity, dag_id, task_id, run_id, message) VALUES (%s, %s, %s, %s, %s)",
                    ("INFO", "cryptosentinel_gdpr_retention", "log_retention_completion", run_id, msg),
                )
    finally:
        conn.close()


default_args = {
    "owner": "sara_hasnaoui",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "on_failure_callback": alert_on_task_failure,
}

with DAG(
    dag_id="cryptosentinel_gdpr_retention",
    description="Purge RGPD hebdomadaire des données Bronze expirées (Delta DELETE + VACUUM + audit sans PII)",
    default_args=default_args,
    start_date=datetime(2026, 12, 1),
    schedule="@weekly",
    catchup=False,
    max_active_runs=1,
    tags=["cryptosentinel", "rgpd", "governance", "m3"],
    params={
        "retention_days": Param(90, type="integer", minimum=1, maximum=3650, description="Durée de rétention Bronze en jours"),
        "vacuum_hours": Param(168, type="integer", minimum=0, maximum=8760, description="Rétention Delta VACUUM en heures"),
        "dry_run": Param(False, type="boolean", description="Si vrai, simule sans supprimer"),
    },
) as dag:
    base_cmd = build_spark_exec_cmd("src/governance/retention_cleanup.py")

    run_bronze_retention_cleanup = BashOperator(
        task_id="run_bronze_retention_cleanup",
        pool=SPARK_POOL,
        execution_timeout=timedelta(minutes=15),
        bash_command=(
            "set -euo pipefail; "
            + base_cmd
            + " --retention-days {{ params.retention_days }}"
            + " --vacuum-hours {{ params.vacuum_hours }}"
            + '{% if params.dry_run %} --dry-run{% endif %}'
        ),
    )

    log_retention_completion = PythonOperator(
        task_id="log_retention_completion",
        python_callable=record_retention_completion,
    )

    run_bronze_retention_cleanup >> log_retention_completion
