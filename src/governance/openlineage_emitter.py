"""Émetteur OpenLineage -> Marquez pour la lignée complète CryptoSentinel (Membre 3).

Trace de bout en bout le parcours :
  Sources (Binance Vision, WebSocket, Postgres CDC)
  -> Kafka -> Bronze Delta -> Silver Delta & Quarantaine
  -> Gold Batch / Speed / Unified -> Machine Learning (MLflow)
  -> Étoile Analytique (Postgres analytics.*) & Serving (serving.*)
  -> Gouvernance & Audit RGPD.

Enrichit chaque dataset avec ses colonnes clés (SchemaDatasetFacet), sa documentation
et ses tags RGPD dans Marquez (`PII`, `PSEUDONYMIZED`, `PUBLIC_MARKET`, `SENSITIVE`, `AUDIT_RGPD`).

Exécution :
  docker exec cs-airflow python3 /opt/airflow/src/governance/openlineage_emitter.py
"""
import argparse
import json
import os
import urllib.error
import urllib.parse
import urllib.request
import uuid
from datetime import datetime, timezone

DEFAULT_MARQUEZ_URL = os.getenv("MARQUEZ_URL", "http://marquez-api:5001")
DEFAULT_NAMESPACE = os.getenv("OPENLINEAGE_NAMESPACE", "cryptosentinel")
PRODUCER = "https://github.com/MalakZaoufy/BigData/tree/sara_hasnaoui/src/governance/openlineage_emitter.py"
SCHEMA_URL = "https://openlineage.io/spec/1-0-5/OpenLineage.json#/definitions/RunEvent"

# Catalogue des datasets avec description, URI physique, tags RGPD et colonnes clés
DATASETS = {
    # --- Sources externes & opérationnelles ---
    "source.binance_vision.monthly_klines_1m": {
        "doc": "Archives mensuelles OHLCV 1m Binance Vision (7 paires crypto). Propriétaire : M1.",
        "uri": "https://data.binance.vision/data/spot/monthly/klines",
        "tags": ["PUBLIC_MARKET"],
        "fields": [("open_time", "STRING"), ("open", "DOUBLE"), ("high", "DOUBLE"), ("low", "DOUBLE"), ("close", "DOUBLE"), ("volume", "DOUBLE")],
    },
    "source.binance_ws.aggTrade": {
        "doc": "Flux temps réel WebSocket Binance @aggTrade (7 paires). Propriétaire : M1.",
        "uri": "wss://stream.binance.com:9443/stream",
        "tags": ["PUBLIC_MARKET"],
        "fields": [("symbol", "STRING"), ("trade_id", "BIGINT"), ("price", "DOUBLE"), ("quantity", "DOUBLE"), ("trade_time_ms", "BIGINT")],
    },
    "source.binance_ws.bookTicker": {
        "doc": "Flux temps réel WebSocket Binance @bookTicker (meilleur bid/ask). Propriétaire : M1.",
        "uri": "wss://stream.binance.com:9443/stream",
        "tags": ["PUBLIC_MARKET"],
        "fields": [("symbol", "STRING"), ("update_id", "BIGINT"), ("best_bid_price", "DOUBLE"), ("best_ask_price", "DOUBLE")],
    },
    "compliance_db.public.traders_simules": {
        "doc": "Comptes traders simulés (PII en clair : full_name, email, ip_address, wallet_address). Propriétaire : M1.",
        "uri": "postgresql://postgres:5432/compliance_db",
        "tags": ["PII", "SENSITIVE"],
        "fields": [("trader_id", "INT"), ("username", "STRING"), ("full_name", "STRING"), ("email", "STRING"), ("ip_address", "STRING"), ("wallet_address", "STRING"), ("country", "STRING"), ("risk_flag", "STRING")],
    },
    "compliance_db.public.clients_compliance": {
        "doc": "Clients / analystes conformité abonnés aux alertes (PII). Propriétaire : M1.",
        "uri": "postgresql://postgres:5432/compliance_db",
        "tags": ["PII", "SENSITIVE"],
        "fields": [("client_id", "INT"), ("full_name", "STRING"), ("email", "STRING"), ("organization", "STRING"), ("alert_threshold", "DECIMAL")],
    },
    # --- Kafka ---
    "kafka.binance.trades.raw": {
        "doc": "Topic Kafka brut des trades temps réel (kafka:9092). Propriétaire : M1.",
        "uri": "kafka://kafka:9092/binance.trades.raw",
        "tags": ["PUBLIC_MARKET"],
        "fields": [("symbol", "STRING"), ("trade_id", "BIGINT"), ("price", "DOUBLE"), ("quantity", "DOUBLE"), ("is_buyer_maker", "BOOLEAN"), ("trade_time_ms", "BIGINT")],
    },
    "kafka.binance.orderbook.raw": {
        "doc": "Topic Kafka brut du carnet d'ordres (kafka:9092). Propriétaire : M1.",
        "uri": "kafka://kafka:9092/binance.orderbook.raw",
        "tags": ["PUBLIC_MARKET"],
        "fields": [("symbol", "STRING"), ("update_id", "BIGINT"), ("best_bid_price", "DOUBLE"), ("best_ask_price", "DOUBLE")],
    },
    "kafka.pg_compliance.public.traders_simules": {
        "doc": "Topic CDC Debezium de compliance_db.traders_simules (enveloppe JSON contenant PII). Propriétaire : M1.",
        "uri": "kafka://kafka:9092/pg_compliance.public.traders_simules",
        "tags": ["PII", "SENSITIVE"],
        "fields": [("payload_before", "STRING"), ("payload_after", "STRING"), ("payload_op", "STRING")],
    },
    # --- Couche Bronze (Delta MinIO) ---
    "bronze.historical_klines": {
        "doc": "Table Delta Bronze brute des klines 1m Binance Vision (s3a://lakehouse/bronze/historical_klines). Propriétaire : M1.",
        "uri": "s3a://lakehouse/bronze/historical_klines",
        "tags": ["PUBLIC_MARKET"],
        "fields": [("symbol", "STRING"), ("open_time", "STRING"), ("open", "STRING"), ("close", "STRING"), ("volume", "STRING"), ("ingestion_timestamp", "TIMESTAMP")],
    },
    "bronze.trades": {
        "doc": "Table Delta Bronze brute des trades Kafka (rétention 90j RGPD). s3a://lakehouse/bronze/trades. Propriétaire : M1.",
        "uri": "s3a://lakehouse/bronze/trades",
        "tags": ["PUBLIC_MARKET"],
        "fields": [("kafka_key", "STRING"), ("raw_value", "STRING"), ("kafka_offset", "BIGINT"), ("ingestion_timestamp", "TIMESTAMP")],
    },
    "bronze.orderbook": {
        "doc": "Table Delta Bronze brute du carnet d'ordres Kafka (rétention 90j). s3a://lakehouse/bronze/orderbook. Propriétaire : M1.",
        "uri": "s3a://lakehouse/bronze/orderbook",
        "tags": ["PUBLIC_MARKET"],
        "fields": [("kafka_key", "STRING"), ("raw_value", "STRING"), ("kafka_offset", "BIGINT"), ("ingestion_timestamp", "TIMESTAMP")],
    },
    "bronze.cdc_traders": {
        "doc": "Table Delta Bronze CDC Debezium traders (PII brute, accès restreint, purge Art. 17 & rétention 90j). s3a://lakehouse/bronze/cdc_traders. Propriétaire : M1.",
        "uri": "s3a://lakehouse/bronze/cdc_traders",
        "tags": ["PII", "SENSITIVE"],
        "fields": [("kafka_key", "STRING"), ("raw_value", "STRING"), ("kafka_offset", "BIGINT"), ("ingestion_timestamp", "TIMESTAMP")],
    },
    # --- Couche Silver & Quarantaine (Delta MinIO) ---
    "silver.historical_klines_1m": {
        "doc": "Table Delta Silver typée et dédupliquée des bougies 1m (s3a://lakehouse/silver/historical_klines_1m). Propriétaire : M1.",
        "uri": "s3a://lakehouse/silver/historical_klines_1m",
        "tags": ["PUBLIC_MARKET"],
        "fields": [("symbol", "STRING"), ("window_start", "TIMESTAMP"), ("open", "DOUBLE"), ("high", "DOUBLE"), ("low", "DOUBLE"), ("close", "DOUBLE"), ("volume", "DOUBLE")],
    },
    "silver.trades": {
        "doc": "Table Delta Silver des trades validés et dédupliqués (s3a://lakehouse/silver/trades). Propriétaire : M1.",
        "uri": "s3a://lakehouse/silver/trades",
        "tags": ["PUBLIC_MARKET"],
        "fields": [("symbol", "STRING"), ("trade_id", "BIGINT"), ("price", "DOUBLE"), ("quantity", "DOUBLE"), ("quote_volume", "DOUBLE"), ("trade_time", "TIMESTAMP")],
    },
    "silver.orderbook": {
        "doc": "Table Delta Silver du carnet d'ordres avec mid_price, spread_bps, orderbook_imbalance (s3a://lakehouse/silver/orderbook). Propriétaire : M1.",
        "uri": "s3a://lakehouse/silver/orderbook",
        "tags": ["PUBLIC_MARKET"],
        "fields": [("symbol", "STRING"), ("update_id", "BIGINT"), ("mid_price", "DOUBLE"), ("spread_bps", "DOUBLE"), ("orderbook_imbalance", "DOUBLE"), ("event_time", "TIMESTAMP")],
    },
    "silver.users_anon": {
        "doc": "Table Delta Silver traders pseudonymisés SHA-256 + sel, zéro PII en clair (s3a://lakehouse/silver/users_anon). Propriétaire : M1.",
        "uri": "s3a://lakehouse/silver/users_anon",
        "tags": ["PSEUDONYMIZED"],
        "fields": [("trader_id", "INT"), ("username", "STRING"), ("email_hash", "STRING"), ("ip_hash", "STRING"), ("wallet_hash", "STRING"), ("country", "STRING"), ("risk_flag", "STRING")],
    },
    "quarantine.trades_rejected": {
        "doc": "Trades rejetés par les règles qualité avec motif rejection_reason (s3a://lakehouse/quarantine/trades_rejected). Propriétaire : M1.",
        "uri": "s3a://lakehouse/quarantine/trades_rejected",
        "tags": ["PUBLIC_MARKET"],
        "fields": [("symbol", "STRING"), ("trade_id", "BIGINT"), ("rejection_reason", "STRING"), ("quarantined_at", "TIMESTAMP")],
    },
    "quarantine.orderbook_rejected": {
        "doc": "Snapshots orderbook rejetés (s3a://lakehouse/quarantine/orderbook_rejected). Propriétaire : M1.",
        "uri": "s3a://lakehouse/quarantine/orderbook_rejected",
        "tags": ["PUBLIC_MARKET"],
        "fields": [("symbol", "STRING"), ("update_id", "BIGINT"), ("rejection_reason", "STRING"), ("quarantined_at", "TIMESTAMP")],
    },
    # --- Couche Gold Lambda & ML (Delta MinIO + MLflow) ---
    "gold.gold_market_windows": {
        "doc": "Batch Layer Gold : bougies 1m + 11 features (s3a://lakehouse/gold/gold_market_windows). Propriétaire : M2.",
        "uri": "s3a://lakehouse/gold/gold_market_windows",
        "tags": ["PUBLIC_MARKET"],
        "fields": [("symbol", "STRING"), ("window_start", "TIMESTAMP"), ("close", "DOUBLE"), ("volume_zscore_30m", "DOUBLE"), ("buy_pressure_ratio", "DOUBLE"), ("realized_vol_15m", "DOUBLE"), ("layer_source", "STRING")],
    },
    "gold._batch_watermark": {
        "doc": "Watermark de fraîcheur du Batch Layer pour la réconciliation Lambda (s3a://lakehouse/gold/_batch_watermark). Propriétaire : M2.",
        "uri": "s3a://lakehouse/gold/_batch_watermark",
        "tags": ["PUBLIC_MARKET"],
        "fields": [("run_id", "STRING"), ("computed_at", "TIMESTAMP"), ("watermark_ts", "TIMESTAMP"), ("rows_total", "INT")],
    },
    "gold.gold_speed_windows": {
        "doc": "Speed Layer Gold : fenêtres 1m scorées en continu (s3a://lakehouse/gold/gold_speed_windows). Propriétaire : M2.",
        "uri": "s3a://lakehouse/gold/gold_speed_windows",
        "tags": ["PUBLIC_MARKET"],
        "fields": [("symbol", "STRING"), ("window_start", "TIMESTAMP"), ("pump_score", "DOUBLE"), ("predicted_vol_5m", "DOUBLE"), ("avg_spread_bps", "DOUBLE"), ("avg_orderbook_imbalance", "DOUBLE")],
    },
    "gold.gold_speed_orderbook_1m": {
        "doc": "Agrégat carnet d'ordres 1m temps réel (s3a://lakehouse/gold/gold_speed_orderbook_1m). Propriétaire : M2.",
        "uri": "s3a://lakehouse/gold/gold_speed_orderbook_1m",
        "tags": ["PUBLIC_MARKET"],
        "fields": [("symbol", "STRING"), ("window_start", "TIMESTAMP"), ("avg_spread_bps", "DOUBLE"), ("avg_orderbook_imbalance", "DOUBLE"), ("orderbook_snapshots", "BIGINT")],
    },
    "gold.gold_realtime_alerts": {
        "doc": "Alertes Pump & Dump temps réel Vert/Orange/Rouge (s3a://lakehouse/gold/gold_realtime_alerts). Propriétaire : M2.",
        "uri": "s3a://lakehouse/gold/gold_realtime_alerts",
        "tags": ["PUBLIC_MARKET"],
        "fields": [("alert_id", "STRING"), ("symbol", "STRING"), ("window_start", "TIMESTAMP"), ("pump_score", "DOUBLE"), ("risk_level", "STRING"), ("reason", "STRING")],
    },
    "gold.gold_market_unified": {
        "doc": "Vue Lambda unifiée (Batch < watermark UNION Speed >= watermark, 0 doublon). s3a://lakehouse/gold/gold_market_unified. Propriétaire : M2.",
        "uri": "s3a://lakehouse/gold/gold_market_unified",
        "tags": ["PUBLIC_MARKET"],
        "fields": [("symbol", "STRING"), ("window_start", "TIMESTAMP"), ("pump_score", "DOUBLE"), ("predicted_vol_5m", "DOUBLE"), ("layer_source", "STRING")],
    },
    "gold.ml_training_set": {
        "doc": "Jeu d'entraînement/test ML sans fuite temporelle (s3a://lakehouse/gold/ml_training_set). Propriétaire : M2.",
        "uri": "s3a://lakehouse/gold/ml_training_set",
        "tags": ["PUBLIC_MARKET"],
        "fields": [("symbol", "STRING"), ("window_start", "TIMESTAMP"), ("split", "STRING"), ("is_synthetic", "BOOLEAN"), ("label_pump_dump", "INT"), ("target_future_vol_5m", "DOUBLE")],
    },
    "mlflow.cryptosentinel_pump_dump": {
        "doc": "Modèle MLflow Registry détection Pump & Dump (RandomForest/GBT, métrique PR-AUC). Propriétaire : M2.",
        "uri": "http://mlflow:5000/#/models/cryptosentinel_pump_dump",
        "tags": ["PUBLIC_MARKET"],
        "fields": [("pr_auc", "DOUBLE"), ("f1", "DOUBLE"), ("stage", "STRING"), ("alias", "STRING")],
    },
    "mlflow.cryptosentinel_volatility": {
        "doc": "Modèle MLflow Registry prédiction volatilité 5m (RandomForest, métrique RMSE). Propriétaire : M2.",
        "uri": "http://mlflow:5000/#/models/cryptosentinel_volatility",
        "tags": ["PUBLIC_MARKET"],
        "fields": [("rmse", "DOUBLE"), ("mae", "DOUBLE"), ("r2", "DOUBLE"), ("stage", "STRING")],
    },
    "gold.gold_fact_market_windows": {
        "doc": "Table de faits du schéma en étoile Gold (s3a://lakehouse/gold/gold_fact_market_windows). Propriétaire : M2.",
        "uri": "s3a://lakehouse/gold/gold_fact_market_windows",
        "tags": ["PUBLIC_MARKET"],
        "fields": [("asset_key", "INT"), ("time_key", "INT"), ("risk_key", "INT"), ("window_start", "TIMESTAMP"), ("volume_usdt", "DOUBLE"), ("realized_vol", "DOUBLE"), ("predicted_vol", "DOUBLE"), ("pump_score", "DOUBLE"), ("is_alert", "BOOLEAN")],
    },
    # --- Postgres analytics_db (Superset & Grafana) ---
    "analytics_db.analytics.gold_fact_market_windows": {
        "doc": "Copie PostgreSQL de la table de faits Gold pour Superset (lecture seule compliance_analyst). Propriétaire : M2/M3.",
        "uri": "postgresql://postgres:5432/analytics_db",
        "tags": ["PUBLIC_MARKET"],
        "fields": [("asset_key", "INT"), ("time_key", "INT"), ("risk_key", "INT"), ("window_start", "TIMESTAMP"), ("volume_usdt", "DOUBLE"), ("realized_vol", "DOUBLE"), ("predicted_vol", "DOUBLE"), ("pump_score", "DOUBLE"), ("is_alert", "BOOLEAN")],
    },
    "analytics_db.serving.latest_windows": {
        "doc": "Fenêtres temps réel des 120 dernières minutes pour Grafana Live Radar (rafraîchissement atomique 10s). Propriétaire : M2/M3.",
        "uri": "postgresql://postgres:5432/analytics_db",
        "tags": ["PUBLIC_MARKET"],
        "fields": [("symbol", "STRING"), ("window_start", "TIMESTAMP"), ("close", "DOUBLE"), ("volume_zscore_30m", "DOUBLE"), ("avg_spread_bps", "DOUBLE"), ("avg_orderbook_imbalance", "DOUBLE"), ("pump_score", "DOUBLE")],
    },
    "analytics_db.serving.realtime_alerts": {
        "doc": "Alertes Pump & Dump des 24 dernières heures pour Grafana & Superset (exportable CSV). Propriétaire : M2/M3.",
        "uri": "postgresql://postgres:5432/analytics_db",
        "tags": ["PUBLIC_MARKET"],
        "fields": [("alert_id", "STRING"), ("symbol", "STRING"), ("risk_level", "STRING"), ("pump_score", "DOUBLE"), ("reason", "STRING"), ("created_at", "TIMESTAMP")],
    },
    "analytics_db.serving.gx_quality_metrics": {
        "doc": "Métriques de qualité Great Expectations exportées vers Postgres pour KPI Superset. Propriétaire : M3.",
        "uri": "postgresql://postgres:5432/analytics_db",
        "tags": ["PUBLIC_MARKET"],
        "fields": [("run_ts_utc", "TIMESTAMP"), ("suite_name", "STRING"), ("evaluated_expectations", "INT"), ("successful_expectations", "INT"), ("success_percent", "DOUBLE")],
    },
    "analytics_db.serving.monitoring_metrics": {
        "doc": "26 contrôles de surveillance M2 (fraîcheur, latence p95, PSI drift, âge modèles) pour Grafana Platform Health. Propriétaire : M2/M3.",
        "uri": "postgresql://postgres:5432/analytics_db",
        "tags": ["PUBLIC_MARKET"],
        "fields": [("ts", "TIMESTAMP"), ("check_name", "STRING"), ("scope", "STRING"), ("value", "DOUBLE"), ("status", "STRING")],
    },
    # --- Audit RGPD ---
    "gold.gdpr_audit_log": {
        "doc": "Preuves d'effacement RGPD Art. 17 sans aucune PII (s3a://lakehouse/gold/gdpr_audit_log). Propriétaire : M1.",
        "uri": "s3a://lakehouse/gold/gdpr_audit_log",
        "tags": ["AUDIT_RGPD"],
        "fields": [("request_id", "STRING"), ("erased_trader_id", "INT"), ("tables_purged", "STRING"), ("vacuum_executed", "BOOLEAN"), ("executed_at_utc", "STRING")],
    },
    "gold.gdpr_retention_log": {
        "doc": "Preuves de purge périodique Bronze RGPD Art. 5(1)(e) sans PII (s3a://lakehouse/gold/gdpr_retention_log). Propriétaire : M3.",
        "uri": "s3a://lakehouse/gold/gdpr_retention_log",
        "tags": ["AUDIT_RGPD"],
        "fields": [("run_id", "STRING"), ("table_path", "STRING"), ("retention_days", "INT"), ("rows_deleted", "BIGINT"), ("vacuum_executed", "BOOLEAN"), ("executed_at_utc", "STRING")],
    },
}

# Chaîne complète des 19 jobs (Sources -> Bronze -> Silver -> Gold -> ML -> Serving -> RGPD)
PIPELINE_JOBS = [
    ("m1_binance_ws_ingestor", "Ingestion WebSocket Binance vers Kafka (M1)", ["source.binance_ws.aggTrade", "source.binance_ws.bookTicker"], ["kafka.binance.trades.raw", "kafka.binance.orderbook.raw"]),
    ("m1_debezium_postgres_cdc", "Capture CDC Debezium depuis compliance_db vers Kafka (M1)", ["compliance_db.public.traders_simules", "compliance_db.public.clients_compliance"], ["kafka.pg_compliance.public.traders_simules"]),
    ("m1_bronze_batch_loader", "Chargement historique Binance Vision vers Bronze Delta (M1)", ["source.binance_vision.monthly_klines_1m"], ["bronze.historical_klines"]),
    ("m1_bronze_stream_writer", "Archivage flux Kafka vers Bronze Delta (M1)", ["kafka.binance.trades.raw", "kafka.binance.orderbook.raw", "kafka.pg_compliance.public.traders_simules"], ["bronze.trades", "bronze.orderbook", "bronze.cdc_traders"]),
    ("m1_bronze_to_silver", "Nettoyage, typage, déduplication Bronze -> Silver + Quarantaine (M1)", ["bronze.historical_klines", "bronze.trades", "bronze.orderbook"], ["silver.historical_klines_1m", "silver.trades", "silver.orderbook", "quarantine.trades_rejected", "quarantine.orderbook_rejected"]),
    ("m1_silver_users_anon", "Pseudonymisation SHA-256 + sel RGPD des traders (M1)", ["bronze.cdc_traders"], ["silver.users_anon"]),
    ("m1_m3_validate_silver_gx", "Contrôle qualité Great Expectations + export KPI Postgres (M1/M3)", ["bronze.historical_klines", "bronze.trades", "bronze.orderbook"], ["analytics_db.serving.gx_quality_metrics"]),
    ("m1_gdpr_right_to_be_forgotten", "Effacement RGPD Art. 17 Delta DELETE + VACUUM(0) (M1)", ["bronze.cdc_traders", "silver.users_anon"], ["gold.gdpr_audit_log"]),
    ("m3_gdpr_retention_cleanup", "Purge périodique RGPD Art. 5(1)(e) des tables Bronze expirées (M3)", ["bronze.trades", "bronze.orderbook", "bronze.cdc_traders"], ["gold.gdpr_retention_log"]),
    ("m2_batch_gold_job", "Batch Layer Lambda : agrégation 1m + 11 features Gold (M2)", ["silver.historical_klines_1m", "silver.trades"], ["gold.gold_market_windows", "gold._batch_watermark"]),
    ("m2_prepare_training_data", "Préparation jeu d'entraînement ML sans fuite temporelle (M2)", ["gold.gold_market_windows"], ["gold.ml_training_set"]),
    ("m2_train_pump_dump", "Entraînement classifieur Pump & Dump RF/GBT -> MLflow (M2)", ["gold.ml_training_set"], ["mlflow.cryptosentinel_pump_dump"]),
    ("m2_train_volatility", "Entraînement régresseur volatilité 5m -> MLflow (M2)", ["gold.ml_training_set"], ["mlflow.cryptosentinel_volatility"]),
    ("m2_speed_streaming_job", "Speed Layer continu : scoring MLflow + alertes temps réel (M2)", ["kafka.binance.trades.raw", "kafka.binance.orderbook.raw", "mlflow.cryptosentinel_pump_dump", "mlflow.cryptosentinel_volatility"], ["gold.gold_speed_windows", "gold.gold_speed_orderbook_1m", "gold.gold_realtime_alerts", "analytics_db.serving.latest_windows", "analytics_db.serving.realtime_alerts"]),
    ("m2_reconcile_gold_view", "Réconciliation Lambda Batch + Speed -> gold_market_unified (M2)", ["gold.gold_market_windows", "gold.gold_speed_windows", "gold._batch_watermark"], ["gold.gold_market_unified"]),
    ("m2_build_gold_cube", "Construction schéma en étoile analytique Gold scoré (M2)", ["gold.gold_market_unified", "gold.ml_training_set", "mlflow.cryptosentinel_pump_dump", "mlflow.cryptosentinel_volatility"], ["gold.gold_fact_market_windows"]),
    ("m2_sync_gold_to_postgres", "Synchronisation JDBC étoile Gold -> Postgres analytics.* (M2)", ["gold.gold_fact_market_windows"], ["analytics_db.analytics.gold_fact_market_windows"]),
    ("m2_monitor_pipeline", "Surveillance 26 contrôles (fraîcheur, p95, PSI drift, modèles) (M2)", ["analytics_db.serving.latest_windows", "analytics_db.serving.realtime_alerts", "gold.gold_speed_windows", "gold._batch_watermark", "mlflow.cryptosentinel_pump_dump", "mlflow.cryptosentinel_volatility"], ["analytics_db.serving.monitoring_metrics"]),
]


def build_dataset_payload(namespace, name):
    """Construit un objet dataset OpenLineage avec facettes schema & documentation."""
    meta = DATASETS[name]
    return {
        "namespace": namespace,
        "name": name,
        "facets": {
            "documentation": {
                "_producer": PRODUCER,
                "_schemaURL": "https://openlineage.io/spec/facets/1-0-0/DocumentationDatasetFacet.json",
                "description": meta["doc"],
            },
            "dataSource": {
                "_producer": PRODUCER,
                "_schemaURL": "https://openlineage.io/spec/facets/1-0-0/DatasourceDatasetFacet.json",
                "name": name,
                "uri": meta["uri"],
            },
            "schema": {
                "_producer": PRODUCER,
                "_schemaURL": "https://openlineage.io/spec/facets/1-0-0/SchemaDatasetFacet.json",
                "fields": [{"name": col, "type": typ} for col, typ in meta["fields"]],
            },
        },
    }


def build_run_events(namespace=DEFAULT_NAMESPACE):
    """Génère la liste des événements OpenLineage (START + COMPLETE) pour toute la chaîne."""
    events = []
    for job_name, job_doc, inputs, outputs in PIPELINE_JOBS:
        run_id = str(uuid.uuid4())
        ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        in_payloads = [build_dataset_payload(namespace, d) for d in inputs]
        out_payloads = [build_dataset_payload(namespace, d) for d in outputs]
        job_obj = {
            "namespace": namespace,
            "name": job_name,
            "facets": {
                "documentation": {
                    "_producer": PRODUCER,
                    "_schemaURL": "https://openlineage.io/spec/facets/1-0-0/DocumentationJobFacet.json",
                    "description": job_doc,
                }
            },
        }
        for ev_type in ("START", "COMPLETE"):
            events.append({
                "eventType": ev_type,
                "eventTime": ts,
                "run": {"runId": run_id},
                "job": job_obj,
                "inputs": in_payloads,
                "outputs": out_payloads if ev_type == "COMPLETE" else [],
                "producer": PRODUCER,
                "schemaURL": SCHEMA_URL,
            })
    return events


def _http_post(url, payload_dict=None):
    """Envoie un POST JSON vers l'API Marquez."""
    data = json.dumps(payload_dict).encode("utf-8") if payload_dict is not None else b""
    req = urllib.request.Request(url, data=data, method="POST", headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=10) as resp:
        return resp.status


def emit_all(marquez_url=DEFAULT_MARQUEZ_URL, namespace=DEFAULT_NAMESPACE, dry_run=False):
    """Émet tous les événements OpenLineage et applique les tags RGPD dans Marquez."""
    events = build_run_events(namespace)
    lineage_url = marquez_url.rstrip("/") + "/api/v1/lineage"

    if dry_run:
        print("[DRY-RUN] %d événements prêts (%d jobs, %d datasets) -> %s" % (len(events), len(PIPELINE_JOBS), len(DATASETS), lineage_url))
        return len(events), 0

    sent = 0
    for ev in events:
        _http_post(lineage_url, ev)
        sent += 1

    tagged = 0
    for ds_name, meta in DATASETS.items():
        ds_enc = urllib.parse.quote(ds_name, safe="")
        for tag in meta.get("tags", []):
            tag_url = "%s/api/v1/namespaces/%s/datasets/%s/tags/%s" % (marquez_url.rstrip("/"), namespace, ds_enc, tag)
            try:
                _http_post(tag_url, None)
                tagged += 1
            except urllib.error.HTTPError as exc:
                print("[WARN] Tag %s sur %s ignoré (HTTP %s)" % (tag, ds_name, exc.code))

    print("[OK] OpenLineage -> Marquez : %d événements émis (%d jobs, %d datasets, %d tags RGPD appliqués)." % (sent, len(PIPELINE_JOBS), len(DATASETS), tagged))
    return sent, tagged


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description="Émet le graphe complet OpenLineage CryptoSentinel vers Marquez.")
    ap.add_argument("--marquez-url", default=DEFAULT_MARQUEZ_URL, help="URL de l'API Marquez (défaut : http://marquez-api:5001)")
    ap.add_argument("--namespace", default=DEFAULT_NAMESPACE, help="Namespace OpenLineage (défaut : cryptosentinel)")
    ap.add_argument("--dry-run", action="store_true", help="Construit les événements sans appel HTTP")
    return ap.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    emit_all(marquez_url=args.marquez_url, namespace=args.namespace, dry_run=args.dry_run)


if __name__ == "__main__":
    main()
