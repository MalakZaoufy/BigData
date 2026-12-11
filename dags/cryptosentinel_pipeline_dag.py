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
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

from common_dag_utils import (
    SPARK_POOL,
    alert_on_task_failure,
    build_spark_exec_cmd,
    build_spark_python_cmd,
)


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

    emit_openlineage_catalog = BashOperator(
        task_id="emit_openlineage_catalog",
        execution_timeout=timedelta(minutes=5),
        bash_command="python3 /opt/airflow/src/governance/openlineage_emitter.py",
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
        >> emit_openlineage_catalog
    )
