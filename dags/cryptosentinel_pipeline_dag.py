"""DAG principal d'orchestration MLOps CryptoSentinel (Membre 3 — Apache Airflow).

Orchestre de bout en bout les scripts développés par le Membre 1 (ingestion, Silver, qualité GX)
et le Membre 2 (Lambda Batch/Reconcile, ML/MLflow, Cube analytique, Serving Postgres, Surveillance),
sans réécrire leur code métier.

Ordre des tâches validé :
  1. ingest_binance_vision_batch         (M1 : download_binance_vision + bronze_batch_loader)
  2. transform_bronze_to_silver          (M1 : bronze_to_silver + silver_users_anon si CDC présent)
  3. validate_silver_great_expectations  (M1 : validate_silver_entry + M3 : export_gx_metrics -> Postgres)
  4. reconcile_lambda_gold               (M2 : batch_gold_job -> reconcile_gold_view -> verify_lambda_reconciliation)
  5. prepare_ml_training_data            (M2 : prepare_training_data)
  6. [train_pump_dump_model || train_volatility_model]  (M2, branche parallèle sécurisée par spark_pool=1)
  7. evaluate_and_promote_mlflow         (M2 : promote_models)
  8. build_analytics_cube                (M2 : build_gold_cube — utilise les modèles Production)
  9. refresh_serving_tables              (M2 : sync_gold_to_postgres + monitor_pipeline)

Note sécurité :
  L'appel à `docker exec cs-spark-master` est strictement encapsulé via une liste blanche de scripts
  autorisés (`ALLOWED_SPARK_SCRIPTS` / `ALLOWED_PYTHON_SCRIPTS`). Aucun script arbitraire n'est accepté.
  Le Speed Layer (`src/lambda/speed_streaming_job.py`) est un service continu hors DAG.
"""
import logging
import re
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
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


default_args = {
    "owner": "sara_hasnaoui",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "on_failure_callback": alert_on_task_failure,
}

with DAG(
    dag_id="cryptosentinel_pipeline",
    description="Orchestration MLOps complète CryptoSentinel : Ingestion -> Silver -> GX -> Lambda -> ML -> Cube -> Serving",
    default_args=default_args,
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["cryptosentinel", "mlops", "lambda", "m3"],
    params={
        "run_bronze_stream_drain": Param(
            False,
            type="boolean",
            description="Si vrai, draine aussi les topics Kafka vers Bronze (bronze_stream_writer.py en mode availableNow).",
        ),
        "skip_ml_retraining": Param(
            False,
            type="boolean",
            description="Si vrai, saute le réentraînement ML (utile pour une démo rapide si les modèles Production existent déjà).",
        ),
    },
) as dag:
    ingest_binance_vision_batch = BashOperator(
        task_id="ingest_binance_vision_batch",
        pool=SPARK_POOL,
        execution_timeout=timedelta(minutes=20),
        bash_command=(
            "set -euo pipefail; "
            + build_spark_python_cmd("src/ingestion/download_binance_vision.py")
            + " && "
            + build_spark_exec_cmd("src/lakehouse/bronze_batch_loader.py")
            + ' && if [ "{{ params.run_bronze_stream_drain }}" = "True" ]; then '
            + build_spark_exec_cmd("src/lakehouse/bronze_stream_writer.py")
            + "; fi"
        ),
    )

    transform_bronze_to_silver = BashOperator(
        task_id="transform_bronze_to_silver",
        pool=SPARK_POOL,
        execution_timeout=timedelta(minutes=15),
        bash_command=(
            "set -euo pipefail; "
            + build_spark_exec_cmd("src/lakehouse/bronze_to_silver.py")
            + " && ("
            + build_spark_exec_cmd("src/lakehouse/silver_users_anon.py")
            + ' || echo "[WARN] silver_users_anon ignoré (bronze/cdc_traders non initialisé)")'
        ),
    )

    validate_silver_great_expectations = BashOperator(
        task_id="validate_silver_great_expectations",
        pool=SPARK_POOL,
        execution_timeout=timedelta(minutes=15),
        bash_command=(
            "set -euo pipefail; "
            + build_spark_exec_cmd("src/quality/validate_silver_entry.py")
            + " && python3 /opt/airflow/src/governance/export_gx_metrics.py"
        ),
    )

    reconcile_lambda_gold = BashOperator(
        task_id="reconcile_lambda_gold",
        pool=SPARK_POOL,
        execution_timeout=timedelta(minutes=20),
        bash_command=(
            "set -euo pipefail; "
            + build_spark_exec_cmd("src/lambda/batch_gold_job.py")
            + " && "
            + build_spark_exec_cmd("src/lambda/reconcile_gold_view.py")
            + " && ("
            + build_spark_exec_cmd("scripts/verify_lambda_reconciliation.py")
            + ' || echo "[WARN] Vérification réconciliation en avertissement (vérifier si Speed Layer actif)")'
        ),
    )

    prepare_ml_training_data = BashOperator(
        task_id="prepare_ml_training_data",
        pool=SPARK_POOL,
        execution_timeout=timedelta(minutes=15),
        bash_command=(
            'set -euo pipefail; if [ "{{ params.skip_ml_retraining }}" = "True" ]; then '
            'echo "[SKIP] prepare_ml_training_data sauté (skip_ml_retraining=True)"; exit 0; fi; '
            + build_spark_exec_cmd("src/ml/prepare_training_data.py")
        ),
    )

    train_pump_dump_model = BashOperator(
        task_id="train_pump_dump_model",
        pool=SPARK_POOL,
        execution_timeout=timedelta(minutes=25),
        bash_command=(
            'set -euo pipefail; if [ "{{ params.skip_ml_retraining }}" = "True" ]; then '
            'echo "[SKIP] train_pump_dump_model sauté (skip_ml_retraining=True)"; exit 0; fi; '
            + build_spark_exec_cmd("src/ml/train_pump_dump.py")
        ),
    )

    train_volatility_model = BashOperator(
        task_id="train_volatility_model",
        pool=SPARK_POOL,
        execution_timeout=timedelta(minutes=25),
        bash_command=(
            'set -euo pipefail; if [ "{{ params.skip_ml_retraining }}" = "True" ]; then '
            'echo "[SKIP] train_volatility_model sauté (skip_ml_retraining=True)"; exit 0; fi; '
            + build_spark_exec_cmd("src/ml/train_volatility.py")
        ),
    )

    evaluate_and_promote_mlflow = BashOperator(
        task_id="evaluate_and_promote_mlflow",
        execution_timeout=timedelta(minutes=5),
        bash_command=(
            'set -euo pipefail; if [ "{{ params.skip_ml_retraining }}" = "True" ]; then '
            'echo "[SKIP] evaluate_and_promote_mlflow sauté (skip_ml_retraining=True)"; exit 0; fi; '
            + build_spark_python_cmd("src/ml/promote_models.py")
        ),
    )

    build_analytics_cube = BashOperator(
        task_id="build_analytics_cube",
        pool=SPARK_POOL,
        execution_timeout=timedelta(minutes=15),
        bash_command=build_spark_exec_cmd("src/analytics/build_gold_cube.py"),
    )

    refresh_serving_tables = BashOperator(
        task_id="refresh_serving_tables",
        pool=SPARK_POOL,
        execution_timeout=timedelta(minutes=15),
        bash_command=(
            "set -euo pipefail; "
            + build_spark_exec_cmd("src/analytics/sync_gold_to_postgres.py")
            + " && ("
            + build_spark_exec_cmd("src/observability/monitor_pipeline.py")
            + ' || echo "[WARN] monitor_pipeline terminé avec avertissement")'
        ),
    )

    (
        ingest_binance_vision_batch
        >> transform_bronze_to_silver
        >> validate_silver_great_expectations
        >> reconcile_lambda_gold
        >> prepare_ml_training_data
        >> [train_pump_dump_model, train_volatility_model]
        >> evaluate_and_promote_mlflow
        >> build_analytics_cube
        >> refresh_serving_tables
    )
