"""Utilitaires partagés pour les DAGs Airflow CryptoSentinel (Membre 3).

Isolé dans un module sans objet DAG afin d'éviter toute duplication de DAG dans le DagBag Airflow.
Encapsule l'exécution `docker exec cs-spark-master` derrière une liste blanche stricte de scripts.
"""
import logging
import re

from airflow.providers.postgres.hooks.postgres import PostgresHook

logger = logging.getLogger(__name__)

SPARK_CONTAINER = "cs-spark-master"
SPARK_SUBMIT = (
    "docker exec %s /opt/spark/bin/spark-submit "
    "--master spark://spark-master:7077 "
    "--driver-memory 768m --executor-memory 1g --total-executor-cores 2"
) % SPARK_CONTAINER
SPARK_APPS = "/opt/spark-apps"
SPARK_POOL = "spark_pool"

# Liste blanche stricte : seuls ces scripts M1/M2/M3 peuvent être soumis dans cs-spark-master
ALLOWED_SPARK_SCRIPTS = frozenset({
    "src/lakehouse/bronze_batch_loader.py",
    "src/lakehouse/bronze_stream_writer.py",
    "src/lakehouse/bronze_to_silver.py",
    "src/lakehouse/silver_users_anon.py",
    "src/quality/validate_silver_entry.py",
    "src/lambda/batch_gold_job.py",
    "src/lambda/reconcile_gold_view.py",
    "scripts/verify_lambda_reconciliation.py",
    "src/ml/prepare_training_data.py",
    "src/ml/train_pump_dump.py",
    "src/ml/train_volatility.py",
    "src/analytics/build_gold_cube.py",
    "src/analytics/sync_gold_to_postgres.py",
    "src/observability/monitor_pipeline.py",
    "src/governance/retention_cleanup.py",
})

ALLOWED_PYTHON_SCRIPTS = frozenset({
    "src/ingestion/download_binance_vision.py",
    "src/ml/promote_models.py",
})

_SAFE_ARGS_RE = re.compile(r"^[A-Za-z0-9_./=:\-\s]*$")


def build_spark_exec_cmd(script_rel_path, extra_args=""):
    """Construit une commande spark-submit validée par liste blanche pour cs-spark-master."""
    if script_rel_path not in ALLOWED_SPARK_SCRIPTS:
        raise ValueError("Script Spark non autorisé par la liste blanche : %s" % script_rel_path)
    if not _SAFE_ARGS_RE.match(extra_args):
        raise ValueError("Arguments CLI non autorisés : %r" % (extra_args,))
    suffix = (" " + extra_args.strip()) if extra_args.strip() else ""
    return "%s %s/%s%s" % (SPARK_SUBMIT, SPARK_APPS, script_rel_path, suffix)


def build_spark_python_cmd(script_rel_path, extra_args=""):
    """Construit une commande python3 validée par liste blanche dans cs-spark-master."""
    if script_rel_path not in ALLOWED_PYTHON_SCRIPTS:
        raise ValueError("Script Python non autorisé par la liste blanche : %s" % script_rel_path)
    if not _SAFE_ARGS_RE.match(extra_args):
        raise ValueError("Arguments CLI non autorisés : %r" % (extra_args,))
    suffix = (" " + extra_args.strip()) if extra_args.strip() else ""
    return "docker exec %s python3 %s/%s%s" % (SPARK_CONTAINER, SPARK_APPS, script_rel_path, suffix)


def alert_on_task_failure(context):
    """Callback d'alerte déclenché en cas d'échec d'une tâche : log structuré + table Postgres serving.pipeline_alerts."""
    ti = context.get("task_instance")
    dag_id = ti.dag_id if ti else "unknown_dag"
    task_id = ti.task_id if ti else "unknown_task"
    run_id = context.get("run_id", "unknown_run")
    exc = str(context.get("exception", "Erreur non précisée"))[:500]
    logger.error("[ALERTE PIPELINE] Echec DAG=%s task=%s run=%s : %s", dag_id, task_id, run_id, exc)

    try:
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
                        ("ERROR", dag_id, task_id, run_id, exc),
                    )
        finally:
            conn.close()
    except Exception as db_exc:
        logger.warning("[ALERTE PIPELINE] Impossible d'écrire dans serving.pipeline_alerts : %s", db_exc)
