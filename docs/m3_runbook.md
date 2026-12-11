# Runbook Membre 3 — Orchestration, BI, Monitoring, Gouvernance & Sécurité

Ce runbook décrit comment démarrer, vérifier et démontrer le périmètre **Membre 3** (`sara_hasnaoui`) sans modifier le code de M1 ni de M2. Toutes les surcharges Docker M3 sont isolées dans `docker-compose.override.yml`.

---

## 1. Prérequis & Préparation `.env` (une seule fois)

```bash
cp .env.example .env
cat .env.m3.example >> .env
# Éditer .env : remplacer les `change_me_...` et générer les 2 clés secrètes (`openssl rand -hex 24`).
# Sur macOS : conserver MLFLOW_HOST_PORT=5050 (évite AirPlay :5000 et Marquez API :5001).
```

> **Ressources mesurées (MacBook Air 8 Go / Apple Silicon `aarch64`, Docker Desktop 4 Go RAM) :**
> Les 8 services M3 (`postgres`, `airflow`, `superset`, `grafana`, `prometheus`, `docker-exporter`, `marquez-api`, `marquez-web`) consomment **~2,05 Go de RAM** au total.

---

## 2. Démarrage & Initialisation complète M3

```bash
# 1. Démarrer tous les services M3 (viz + governance inclut désormais airflow via docker-compose.override.yml)
docker compose --profile viz --profile governance up -d --build

# 2. Initialiser analytics_db (script M2, idempotent) + vues BI M3
bash scripts/init_analytics_db.sh
docker exec -i cs-postgres psql -U cryptosentinel -d analytics_db < sql/superset_views.sql

# (Optionnel en local sans Spark actif : jeu d'aperçu dev_preview remplacé dès que M2 tourne)
docker exec -i cs-postgres psql -U cryptosentinel -d analytics_db < scripts/seed_dev_preview_data.sql

# 3. Initialiser Airflow (pool spark_pool=1 + 4 connexions)
bash scripts/init_airflow_connections.sh

# 4. Construire le dashboard Superset (ou importer dashboards/superset/cryptosentinel_executive_compliance.zip)
docker exec -i cs-superset python - < scripts/build_superset_dashboard.py

# 5. Créer le namespace Marquez et émettre le lineage complet (18 jobs, 35 datasets, 39 tags RGPD)
curl -s -X PUT http://localhost:5001/api/v1/namespaces/cryptosentinel \
  -H "Content-Type: application/json" \
  -d '{"ownerName":"cryptosentinel_team","description":"CryptoSentinel Big Data & MLOps Platform (EMSI)"}'
docker exec cs-airflow python3 /opt/airflow/src/governance/openlineage_emitter.py

# 6. Appliquer le RBAC sur 5 couches (PostgreSQL, Airflow, Grafana, Superset, MinIO si actif)
bash scripts/init_rbac_all.sh
```

---

## 3. URLs des interfaces (soutenance)

| Service | URL | Rôle / Détail |
| :--- | :--- | :--- |
| **Apache Airflow** | `http://localhost:8080` | DAGs `cryptosentinel_pipeline` & `cryptosentinel_gdpr_retention` |
| **Apache Superset** | `http://localhost:8088` | Dashboard `CryptoSentinel Executive & Compliance` (9 visuels, 3 filtres globaux, export CSV) |
| **Grafana** | `http://localhost:3000` | Dashboards auto-provisionnés : `CryptoSentinel Live Radar` (5 s) & `Platform Health` (10 s) |
| **Prometheus** | `http://localhost:9090` | Targets `docker-containers`, `kafka-exporter`, `spark-master`, `spark-applications` |
| **Marquez Web** | `http://localhost:3001` | Graphe de lignée OpenLineage (`cryptosentinel`, 18 jobs, 35 datasets, tags RGPD) |
| **Marquez API** | `http://localhost:5001/api/v1/namespaces` | API REST OpenLineage / Marquez |

---

## 4. Commandes de vérification & tests

```bash
# 1. Vérifier 0 erreur d'import Airflow et l'arbre des DAGs
docker exec cs-airflow bash -c "airflow dags list-import-errors && airflow tasks list cryptosentinel_pipeline --tree"

# 2. Tests de sécurité RBAC (positifs + négatifs sur compliance_analyst)
bash scripts/test_rbac_security.sh

# 3. Export versionnable Superset avec contrôle anti-secret automatique
bash scripts/export_superset_dashboard.sh

# 4. Vérifier la syntaxe Prometheus
docker exec cs-prometheus promtool check config /etc/prometheus/prometheus.yml

# 5. Vérifier le graphe OpenLineage dans Marquez (18 jobs, 35 datasets)
curl -s "http://localhost:5001/api/v1/lineage?nodeId=dataset:cryptosentinel:analytics_db.analytics.gold_fact_market_windows&depth=10" \
  | python3 -c "import sys,json; g=json.load(sys.stdin)['graph']; print(len([n for n in g if n['type']=='JOB']), 'jobs,', len([n for n in g if n['type']=='DATASET']), 'datasets')"
```

---

## 5. Scénario de démonstration unifiée avec M1 & M2 (`--profile all`)

Sur une machine 16 Go RAM (ou en deux temps sur 8 Go RAM) :
1. **Démarrer la stack complète** : `docker compose --profile all up -d --build` (après `MLFLOW_HOST_PORT=5050` sur Mac).
2. **Appliquer MinIO RBAC** : `bash scripts/init_rbac_minio.sh` puis `bash scripts/test_rbac_security.sh` (active aussi le test S3 Gold autorisé / Bronze refusé).
3. **Orchestration Airflow** : montrer le graphe `cryptosentinel_pipeline` (`http://localhost:8080`), le pool `spark_pool=1`, et déclencher `cryptosentinel_gdpr_retention` (avec `dry_run=True` pour une démo rapide sans effacer les données de soutenance).
4. **Temps réel Grafana** : lancer le Speed Layer M2 (`speed_streaming_job.py`) + `demo_pump_dump.py --symbol PEPEUSDT --duration 100` → observer en direct dans **CryptoSentinel Live Radar** (refresh 5 s) la hausse de `volume_zscore_30m` et l'alerte **Rouge** (`PEPEUSDT`).
5. **Décisionnel Superset** : filtrer par `Catégorie = Memecoin` puis exporter le Journal des incidents en CSV.
6. **Gouvernance & Sécurité** : afficher le graphe complet dans **Marquez Web** (`http://localhost:3001`) puis montrer le résultat `PASS` de `scripts/test_rbac_security.sh` (connexion `compliance_analyst` bloquée sur `compliance_db` PII et en lecture seule dans Grafana/Superset/Airflow).
