# PR — Membre 3 : Orchestration Airflow, BI Superset, Monitoring Grafana/Prometheus, Gouvernance Marquez & Sécurité RBAC/RGPD

Branche : `sara_hasnaoui` (basée sur `zakaria-khamlich`, incluant M1 + M2).

## Résumé des réalisations

Toutes les surcharges Docker M3 sont **isolées dans `docker-compose.override.yml`** : **aucun fichier métier ou infra de M1/M2 (`docker-compose.yml`, `.env.example`, `src/ingestion`, `src/lakehouse`, `src/quality`, `src/lambda`, `src/ml`, `src/analytics`) n'a été modifié.**

### 1. Infrastructure isolée M3
- `docker-compose.override.yml` : ajoute le profil `viz` à `airflow`, déplace les secrets M3 vers `.env`, active OpenLineage vers `marquez-api:5001`, monte la config Marquez corrigée et ajoute les exporteurs Prometheus (`docker-exporter` ARM64/AMD64 + `kafka-exporter`).
- `docker/airflow/Dockerfile` : image légère ajoutant uniquement le CLI `docker:27-cli` (~15 Mo) + providers OpenLineage/Postgres/Amazon/Spark (nécessaire car Spark tourne en Python 3.8 vs Airflow en Python 3.11).
- `docker/marquez/marquez.yml` : corrige les identifiants DB codés en dur dans `marquez.dev.yml` (zéro secret en clair + tags RGPD natifs).
- `.env.m3.example` : variables M3 sans secret réel + `MLFLOW_HOST_PORT=5050` (résout le conflit macOS AirPlay `:5000` / Marquez `:5001`).

### 2. Orchestration Apache Airflow (`dags/`)
- `dags/common_dag_utils.py` : encapsulation liste blanche stricte pour `docker exec cs-spark-master` + callback `alert_on_task_failure` écrivant dans `analytics_db.serving.pipeline_alerts`.
- `dags/cryptosentinel_pipeline_dag.py` : DAG principal (`@daily` + manuel, `spark_pool=1`, `retries=2`) orchestrant :
  `ingest_binance_vision_batch` → `transform_bronze_to_silver` → `validate_silver_great_expectations` → `reconcile_lambda_gold` → `prepare_ml_training_data` → `[train_pump_dump_model || train_volatility_model]` → `evaluate_and_promote_mlflow` → `build_analytics_cube` → `refresh_serving_tables` → `emit_openlineage_catalog`.
- `dags/gdpr_retention_dag.py` + `src/governance/retention_cleanup.py` : purge périodique RGPD Art. 5(1)(e) de la couche Bronze (`DELETE` + `VACUUM` + preuve sans PII dans `gold/gdpr_retention_log`).
- `src/governance/export_gx_metrics.py` : pont des résultats Great Expectations (M1) vers `analytics_db.serving.gx_quality_metrics` pour Superset.
- `scripts/init_airflow_connections.sh` : pool `spark_pool` (1 slot) + connexions `spark_default`, `minio_s3`, `postgres_compliance`, `postgres_analytics`.

### 3. Visualisation Décisionnelle Apache Superset (`dashboards/superset/`)
- `sql/superset_views.sql` : schéma contractuel M2 + vues BI `analytics.v_market_windows_enriched`, `serving.v_realtime_alerts_export`, `serving.gx_quality_latest`.
- `scripts/build_superset_dashboard.py` & `scripts/export_superset_dashboard.sh` : dashboard **CryptoSentinel Executive & Compliance** (9 visualisations dont 4 KPIs, Heatmap session×catégorie, Top actifs risqués, Volatilité prédite vs réalisée hors échantillon, Évolution alertes, Journal incidents exportable CSV + 3 filtres globaux Actif/Catégorie/Période) exporté et versionné sans secret dans `dashboards/superset/cryptosentinel_executive_compliance.zip`.

### 4. Monitoring Temps Réel Grafana & Prometheus (`monitoring/`, `dashboards/grafana/`)
- `monitoring/prometheus.yml` + `monitoring/docker_exporter/` (micro-exporteur CPU/RAM natif ARM64/AMD64, socket Docker `:ro`).
- Provisioning automatique 100 % Git : `datasources/datasources.yml` (`Prometheus` + `CryptoSentinel Postgres`), `dashboards/dashboards.yml`, et les 2 dashboards JSON :
  - **CryptoSentinel Live Radar** (refresh `5s`, prix, `volume_zscore_30m`, `avg_orderbook_imbalance`, `avg_spread_bps`, `pump_score`, alertes, seuils Vert/Orange/Rouge).
  - **Platform Health** (CPU/RAM conteneurs `cs-*`, débit & lag Kafka, latence Spark/p95 + intégration contrôles & PSI M2).

### 5. Gouvernance, OpenLineage, Catalogue & Sécurité RBAC/RGPD (`docs/`, `scripts/`)
- `src/governance/openlineage_emitter.py` : graphe complet Marquez (`18 jobs`, `35 datasets`, `39 tags RGPD`).
- `docs/data_catalog.md` : dictionnaire complet des données (couches, colonnes, propriétaires, fraîcheur, rétention, classification RGPD).
- `sql/init_rbac_postgres.sql`, `scripts/minio_policies/*`, `scripts/init_rbac_minio.sh`, `scripts/init_rbac_all.sh`, `scripts/test_rbac_security.sh` : RBAC (`admin`, `data_engineer`, `compliance_analyst`) déployé et vérifié (`7 PASS | 0 FAIL` sur PostgreSQL, Grafana, Airflow, Superset + MinIO prêt dès `--profile core`).
- `docs/governance_rgpd_rbac.md` & `docs/m3_runbook.md` + `tests/test_dags_and_governance.py`.

## Vérification
Voir `docs/m3_runbook.md` §4 (`airflow dags list-import-errors`, `scripts/test_rbac_security.sh`, `scripts/export_superset_dashboard.sh`, `promtool check config`).
