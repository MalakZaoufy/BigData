"""Tests unitaires Membre 3 : rétention RGPD, export métriques GX et structure des DAGs Airflow.

Les tests sans dépendance Airflow tournent partout (y compris dans `bash scripts/run_tests.sh` côté Spark).
Les tests sur les DAGs Airflow sont automatiquement exécutés lorsqu'Airflow est installé (`cs-airflow`).
"""
import json
import os
import sys

import pytest

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(REPO_ROOT, "src"))
sys.path.insert(0, os.path.join(REPO_ROOT, "dags"))

from governance.export_gx_metrics import parse_gx_validation_dir  # noqa: E402
from governance.openlineage_emitter import DATASETS, PIPELINE_JOBS, build_run_events  # noqa: E402
from governance.retention_cleanup import build_cutoff_condition, validate_retention_args  # noqa: E402


# ----------------------------------------------------------------------------- Tests Rétention RGPD
def test_retention_condition_valid():
    cond = build_cutoff_condition(90)
    assert "ingestion_timestamp" in cond
    assert "INTERVAL 90 DAYS" in cond


def test_retention_args_reject_invalid():
    with pytest.raises(ValueError):
        validate_retention_args(0, 168)
    with pytest.raises(ValueError):
        validate_retention_args(90, -1)
    with pytest.raises(ValueError):
        build_cutoff_condition(30, "ts; DROP TABLE x")


# ----------------------------------------------------------------------------- Tests Export GX
def test_parse_gx_validation_dir_empty(tmp_path):
    assert parse_gx_validation_dir(str(tmp_path)) == []


def test_parse_gx_validation_dir_aggregates_suites(tmp_path):
    s1 = tmp_path / "suite_market_trades" / "run1"
    s2 = tmp_path / "suite_orderbook" / "run1"
    s1.mkdir(parents=True)
    s2.mkdir(parents=True)

    (s1 / "val1.json").write_text(
        json.dumps({
            "success": True,
            "meta": {"expectation_suite_name": "suite_market_trades", "validation_time": "20261210T100000.000000Z"},
            "statistics": {"evaluated_expectations": 6, "successful_expectations": 6, "unsuccessful_expectations": 0, "success_percent": 100.0},
        }),
        encoding="utf-8",
    )
    (s2 / "val2.json").write_text(
        json.dumps({
            "success": False,
            "meta": {"expectation_suite_name": "suite_orderbook", "validation_time": "20261210T100500.000000Z"},
            "statistics": {"evaluated_expectations": 5, "successful_expectations": 4, "unsuccessful_expectations": 1, "success_percent": 80.0},
        }),
        encoding="utf-8",
    )

    rows = parse_gx_validation_dir(str(tmp_path))
    by_suite = {r["suite_name"]: r for r in rows}
    assert set(by_suite.keys()) == {"suite_market_trades", "suite_orderbook", "__ALL__"}
    assert by_suite["__ALL__"]["evaluated_expectations"] == 11
    assert by_suite["__ALL__"]["successful_expectations"] == 10
    assert by_suite["__ALL__"]["success_percent"] == pytest.approx(90.91, abs=0.01)
    assert by_suite["__ALL__"]["success"] is False


# ----------------------------------------------------------------------------- Tests DAGs Airflow (exécutés si Airflow installé)
def test_airflow_dags_structure_and_whitelist():
    pytest.importorskip("airflow")
    import cryptosentinel_pipeline_dag as main_mod
    import gdpr_retention_dag as gdpr_mod

    # 1. Vérifier la liste blanche de sécurité docker exec
    with pytest.raises(ValueError):
        main_mod.build_spark_exec_cmd("src/unknown/evil.py")
    with pytest.raises(ValueError):
        main_mod.build_spark_exec_cmd("src/lambda/batch_gold_job.py", "; rm -rf /")
    assert "spark-submit" in main_mod.build_spark_exec_cmd("src/lambda/batch_gold_job.py")

    # 2. Vérifier l'ordre exact validé sur le DAG principal
    dag = main_mod.dag
    assert dag.dag_id == "cryptosentinel_pipeline"
    expected_tasks = {
        "ingest_binance_vision_batch",
        "transform_bronze_to_silver",
        "validate_silver_great_expectations",
        "reconcile_lambda_gold",
        "prepare_ml_training_data",
        "train_pump_dump_model",
        "train_volatility_model",
        "evaluate_and_promote_mlflow",
        "build_analytics_cube",
        "refresh_serving_tables",
        "emit_openlineage_catalog",
    }
    assert set(dag.task_ids) == expected_tasks

    # Ordre validé : transform_bronze_to_silver AVANT validate_silver_great_expectations
    assert "validate_silver_great_expectations" in dag.get_task("transform_bronze_to_silver").downstream_task_ids
    # Parallélisme ML
    assert dag.get_task("prepare_ml_training_data").downstream_task_ids == {"train_pump_dump_model", "train_volatility_model"}
    assert dag.get_task("evaluate_and_promote_mlflow").upstream_task_ids == {"train_pump_dump_model", "train_volatility_model"}
    # Cube APRÈS promotion MLflow
    assert "build_analytics_cube" in dag.get_task("evaluate_and_promote_mlflow").downstream_task_ids
    assert "refresh_serving_tables" in dag.get_task("build_analytics_cube").downstream_task_ids
    assert "emit_openlineage_catalog" in dag.get_task("refresh_serving_tables").downstream_task_ids
    # Pool Spark = spark_pool sur les tâches Spark
    for tid in expected_tasks - {"evaluate_and_promote_mlflow", "emit_openlineage_catalog"}:
        assert dag.get_task(tid).pool == "spark_pool"


def test_openlineage_emitter_events_consistent():
    events = build_run_events("cryptosentinel")
    assert len(events) == 2 * len(PIPELINE_JOBS)
    assert len(DATASETS) >= 25
    for _job, _doc, ins, outs in PIPELINE_JOBS:
        for ds in ins + outs:
            assert ds in DATASETS, "Dataset manquant dans DATASETS: %s" % ds

    # 3. Vérifier le DAG de rétention RGPD
    gdpr_dag = gdpr_mod.dag
    assert gdpr_dag.dag_id == "cryptosentinel_gdpr_retention"
    assert set(gdpr_dag.task_ids) == {"run_bronze_retention_cleanup", "log_retention_completion"}
    assert "log_retention_completion" in gdpr_dag.get_task("run_bronze_retention_cleanup").downstream_task_ids
