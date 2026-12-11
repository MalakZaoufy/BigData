# Gouvernance, Conformité RGPD et Sécurité RBAC — CryptoSentinel (Membre 3)

Ce document décrit les mesures de conformité **RGPD**, la matrice de contrôle d'accès par rôle (**RBAC**), les tests de sécurité réalisés et les limites connues des services Open Source utilisés en environnement académique local.

---

## 1. Conformité RGPD (de bout en bout)

### 1.1 Registre synthétique des traitements contenant des PII

| Traitement | Source / Tables concernées | Données personnelles (PII) | Base légale | Mesures techniques | Propriétaire |
| :--- | :--- | :--- | :--- | :--- | :--- |
| Surveillance comptes traders simulés | `compliance_db.public.traders_simules` → `kafka:pg_compliance.*` → `bronze/cdc_traders` → `silver/users_anon` | `full_name`, `email`, `ip_address`, `wallet_address` | Intérêt légitime / obligation de conformité anti-abus de marché (simulation académique) | Minimisation (`full_name` supprimé en Silver) + pseudonymisation SHA-256 + sel (`RGPD_SALT`) dans `silver/users_anon` | M1 |
| Gestion abonnements alertes | `compliance_db.public.clients_compliance` | `full_name`, `email` | Exécution du service d'alerte | Isolation dans `compliance_db` (accès bloqué au rôle `compliance_analyst`) | M1 |
| Droit à l'oubli (Art. 17 RGPD) | `bronze/cdc_traders`, `silver/users_anon` → `gold/gdpr_audit_log` | Effacement complet par `trader_id` | Obligation légale (Art. 17) | `src/governance/gdpr_right_to_be_forgotten.py` : Delta `DELETE` + `VACUUM(0)` (purge physique Time Travel) + preuve d'audit sans PII | M1 |
| Limitation de conservation (Art. 5(1)(e)) | `bronze/trades`, `bronze/orderbook`, `bronze/cdc_traders` → `gold/gdpr_retention_log` | Purge automatique des données Bronze > 90 jours | Principe de minimisation temporelle | DAG Airflow `cryptosentinel_gdpr_retention` (`@weekly`) → `src/governance/retention_cleanup.py` (`DELETE` + `VACUUM` + audit sans PII) | M3 |
| Analyse décisionnelle & Monitoring | `gold/*`, `analytics_db.analytics.*`, `analytics_db.serving.*` | **Aucune PII** (données publiques de marché uniquement) | Intérêt légitime | Séparation physique des bases (`analytics_db` vs `compliance_db`) + accès lecture seule | M2 / M3 |

### 1.2 Gestion des secrets et hygiène Git
- **Aucun mot de passe ni clé secrète en clair dans Git** sur les ajouts M3 : tous les secrets (`AIRFLOW_SECRET_KEY`, `SUPERSET_SECRET_KEY`, identifiants admin et comptes RBAC) sont stockés uniquement dans `.env` (ignoré par `.gitignore`).
- Les exports Superset (`scripts/export_superset_dashboard.sh`) incluent un contrôle automatique bloquant tout export contenant un secret issu de `.env`.
- Les tags RGPD (`PII`, `SENSITIVE`, `PSEUDONYMIZED`, `PUBLIC_MARKET`, `AUDIT_RGPD`) sont propagés dans **Marquez** (`http://localhost:3001`) sur chaque dataset du catalogue.

---

## 2. Matrice RBAC (3 rôles × 5 couches)

| Service / Couche | `admin` | `data_engineer` | `compliance_analyst` |
| :--- | :--- | :--- | :--- |
| **PostgreSQL** (`compliance_db` — PII) | Superuser (tous droits) | `CONNECT` (ingénierie) | **ACCÈS REFUSÉ (`REVOKE CONNECT`)** |
| **PostgreSQL** (`analytics_db` — Gold/Serving) | Superuser (tous droits) | Lecture + Écriture (`analytics`, `serving`) | **Lecture seule (`SELECT` uniquement)** + `ALTER DEFAULT PRIVILEGES` |
| **PostgreSQL** (bases techniques `airflow_db`, `mlflow_db`, `superset_db`, `marquez_db`) | Superuser | **ACCÈS REFUSÉ** | **ACCÈS REFUSÉ** |
| **MinIO S3** (`lakehouse/bronze`, `silver`, `quarantine`) | Root Admin | Lecture + Écriture (`data-engineer-rw`) | **REFUS EXPLICITE (`Deny s3:*`)** |
| **MinIO S3** (`lakehouse/gold/*`) | Root Admin | Lecture + Écriture | **Lecture seule (`s3:GetObject`, `ListBucket` préfixe `gold/*`)** |
| **Apache Superset** | `Admin` (tous droits) | `Alpha` (datasets, charts, SQL Lab) | **`ComplianceAnalyst`** (lecture seule sur les 3 vues Gold/Serving + dashboard Executive & Compliance, **sans SQL Lab**, sans édition) |
| **Grafana** | `Admin` (tous droits) | `Editor` (édition dashboards) | **`Viewer`** (lecture seule stricte, création/édition refusée HTTP 403) |
| **Apache Airflow** | `Admin` (RBAC, connexions, DAGs) | `Op` (déclenchement et suivi DAGs, pas de gestion RBAC) | **`Viewer`** (consultation uniquement, aucun déclenchement de DAG, aucune lecture des `Connections`/secrets) |

### Déploiement & scripts
- Initialisation complète idempotente : `bash scripts/init_rbac_all.sh`
- Politiques MinIO S3 : `scripts/minio_policies/compliance_analyst_ro.json` & `data_engineer_rw.json`
- Politique PostgreSQL : `sql/init_rbac_postgres.sql`

---

## 3. Sécurité du socket Docker (`/var/run/docker.sock`)

Deux conteneurs M3 utilisent le socket Docker local dans `docker-compose.override.yml` :
1. **`cs-airflow`** (`/var/run/docker.sock`) : nécessaire en environnement Docker Compose local parce que Spark (`apache/spark:3.5.3-python3`) tourne sous **Python 3.8** alors qu'Airflow tourne sous **Python 3.11** (PySpark rejette une soumission directe driver 3.11 → worker 3.8).
   - **Mesures de réduction de surface d'attaque** : socket monté **uniquement** sur `airflow` ; toutes les commandes `docker exec cs-spark-master` passent par la liste blanche stricte (`ALLOWED_SPARK_SCRIPTS` / `ALLOWED_PYTHON_SCRIPTS`) et une regex d'arguments dans `dags/common_dag_utils.py`.
2. **`cs-docker-exporter`** (`/var/run/docker.sock:ro`) : monté strictement en **lecture seule** pour relever CPU/RAM des conteneurs `cs-*` (alternative légère compatible Apple Silicon ARM64 à `cAdvisor`).

**Architecture cible en production :** remplacer le montage direct du socket Docker par un proxy filtrant (`tecnativa/docker-socket-proxy` avec `CONTAINERS=1, POST=1, EXEC=1` uniquement) ou migrer l'orchestration Spark vers `KubernetesPodOperator` / `SparkKubernetesOperator` avec comptes de service isolés.

---

## 4. Tests de sécurité exécutés (`scripts/test_rbac_security.sh`)

Les tests automatisés vérifient à la fois les accès **positifs** (ce que `compliance_analyst` doit pouvoir consulter) et **négatifs** (ce qui doit être bloqué) :

| # | Couche | Scénario testé (`compliance_analyst`) | Attendu | Résultat vérifié |
| :--- | :--- | :--- | :--- | :--- |
| 1 | PostgreSQL | `SELECT count(*) FROM analytics.gold_fact_market_windows` (`analytics_db`) | Autorisé | **PASS** |
| 2 | PostgreSQL | Connexion `compliance_db` + `SELECT * FROM traders_simules` (PII) | **Refusé (`permission denied`)** | **PASS** |
| 3 | PostgreSQL | `DELETE FROM analytics.gold_fact_market_windows` (`analytics_db`) | **Refusé (`permission denied`)** | **PASS** |
| 4 | Grafana | `GET /api/search?type=dash-db` (lecture dashboards) | Autorisé (`HTTP 200`) | **PASS** |
| 5 | Grafana | `POST /api/dashboards/db` (création/modification dashboard) | **Refusé (`HTTP 403`)** | **PASS** |
| 6 | Airflow | Rôle `Viewer` : absence de `can_create on DAG Runs` et `can_read on Connections` | Bloqué | **PASS** |
| 7 | Superset | Rôle `ComplianceAnalyst` : lecture des 3 vues Gold/Serving, absence `can_sqllab` & `all_database_access` | Bloqué | **PASS** |
| 8 | MinIO S3 | `mc ls lakehouse/gold/` (autorisé) vs `mc ls lakehouse/bronze/` (refusé `Access Denied`) | Gold OK / Bronze DENY | Vérifiable dès que `cs-minio` (`--profile core`) est actif |

---

## 5. Limites honnêtes des services OSS (environnement académique local)

1. **MLflow Tracking Server (`v2.16.2`), Marquez (`0.49.0`) et Spark Master UI (`:8081`)** : déployés en mode Open Source sans authentification native activée localement. En production, ces interfaces doivent être placées derrière un reverse-proxy (Nginx / Traefik / Envoy) avec authentification centralisée **OIDC / Keycloak** et chiffrement **TLS/HTTPS**.
2. **Chiffrement des connexions Airflow (Fernet key)** : `AIRFLOW__CORE__FERNET_KEY` n'est pas imposé dans le `docker-compose.yml` de base (warning `empty cryptography key` dans les logs Airflow) ; en production, générer une clé Fernet dédiée dans un gestionnaire de secrets (Vault / AWS Secrets Manager).
3. **Identifiants par défaut M1** : le fichier `docker-compose.yml` initial et `docker/spark/spark-defaults.conf` conservent des identifiants de développement local pour les services M1/M2 (laissés intacts par respect de séparation des responsabilités) ; tous les services M3 sont surchargés via `docker-compose.override.yml` et `.env`.
