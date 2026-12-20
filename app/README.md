# Interface Streamlit CryptoSentinel

Application locale de 8 vues qui présente le pipeline Lambda + Médaillon : marché en direct, alertes, analyse OLAP, modèles ML, surveillance, gouvernance, démo.
Chaque valeur vient d'une source réelle (Postgres, MLflow, Marquez, Delta sur MinIO, Kafka) ou d'un **instantané daté** ; chaque vue affiche un bandeau :

- vert **EN DIRECT** : la source a répondu à l'instant. Si sa dernière donnée est ancienne (> 15 min), le bandeau le dit (`⚠ dernière donnée du …`) ;
- ambre **DONNÉES DU <date> (source hors ligne)** : instantané. Il n'est jamais présenté comme du direct ;
- gris **AUCUNE DONNÉE** : ni source ni instantané, avec la raison.

## Installation

```bash
cd "/Users/zakiii/Big Data /BigData"          # espace final dans « Big Data » : garder les guillemets
/opt/homebrew/bin/python3.11 -m venv app/.venv  # venv local, ignoré par Git
app/.venv/bin/pip install -r app/requirements.txt
cp -n .env.example .env                        # puis renseigner .env (jamais commité)
```

## Variables d'environnement (noms seulement)

Lues dans `.env` (ou l'environnement) :
`POSTGRES_USER`, `POSTGRES_PASSWORD`, `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD`, `MLFLOW_HOST_PORT` (5050 sur macOS : AirPlay occupe 5000), et en option
`PG_HOST`, `PG_PORT`, `PG_DB`, `MLFLOW_URL`, `MARQUEZ_URL`, `MINIO_HOST_ENDPOINT`, `KAFKA_HOST_BOOTSTRAP`, `SPARK_UI_URL`, `SNAPSHOT_DIR`, `ENABLE_DEMO_ACTIONS`.
Les valeurs par défaut visent `localhost` (Postgres 5432, MinIO 9000, Kafka 29092, Marquez 5001, Spark UI 8081).

## Lancement (une commande)

```bash
app/.venv/bin/streamlit run app/main.py
```

Stack minimale pour le direct (sans Airflow, Kafka Connect, Kafka UI, Superset ni Grafana : RAM) :
`docker compose up -d postgres minio kafka mlflow` (+ `spark-master spark-worker` pour lancer le speed layer, + `docker compose --profile governance up -d marquez-api` pour le lignage).
Sans stack, l'application fonctionne sur les instantanés de `app/snapshots/`.

## Instantanés

Stack allumée : `app/.venv/bin/python -m app.tools.capture_snapshot`.
Il écrit `app/snapshots/*.parquet|json` avec la date de capture (UTC) et l'âge de la donnée. Il **refuse** d'écrire une colonne PII (`full_name`, `email`, `ip_address`, `wallet_*`), un motif de secret ou une valeur secrète du `.env`.
Les tables sont échantillonnées (≤ 5 000 lignes). Seuls les résultats « live » sont capturés. Marquez n'est capturé que s'il tourne.

## Vérifications

```bash
app/.venv/bin/pytest tests/app -q                                     # tests (sources factices)
app/.venv/bin/ruff check app tests/app --config app/ruff.toml         # lint
app/.venv/bin/python -m app.tools.verify_pages "stack ALLUMÉE"        # 8 vues contre les VRAIES sources
app/.venv/bin/python -m app.tools.check_honesty                       # chiffres de la page Modèles et de la doc vs MLflow
```
Preuves enregistrées : `docs/verification_logs/app_*.txt`, captures `docs/screenshots/app/` (navigateur, stack allumée et éteinte).

## Démo (actions Docker)

Désactivée par défaut. Pour l'activer : `ENABLE_DEMO_ACTIONS=1`, puis démarrer vous-même `cs-binance-ingestor` (l'application ne le démarre jamais). Le bouton exige deux étapes (jeton à usage unique de 60 s), n'accepte qu'un symbole d'une liste fixe (PEPEUSDT, DOGEUSDT, SHIBUSDT) et n'exécute que trois commandes `docker` en liste blanche, sans shell, avec délai maximal.

## Limites affichées dans l'interface (sources dans `docs/m2_metrics_source.md`)

Précision du détecteur de pump sur cas réels ≈ 0,13 (9 positifs réels), 84,1 % de positifs d'entraînement synthétiques, latence d'alerte 31 à 63 s pour une cible de 30 s, dérive PSI (max 2,70) de cause non établie, retard du batch lu sur le watermark réel.

## État réel au 2026-12-20 (mesuré)

| Page | Pile allumée + speed layer | Pile éteinte |
|---|---|---|
| 1 Vue d'ensemble | direct | instantané daté (sondes de services restent en direct) |
| 2 Marché | direct (fenêtres de moins de ~2 min quand le speed tient son rythme, voir limites) | instantané |
| 3 Alertes | direct | instantané |
| 4 OLAP | direct | instantané |
| 5 Modèles ML | direct (runs MLflow du 2026-12-06 : bandeau d'ancienneté) | instantané |
| 6 Surveillance | direct (relevé du 2026-12-20) | instantané |
| 7 Gouvernance | direct : vrais runs GX du 2026-12-20, lignage Marquez ; audit RGPD : journal du droit à l'oubli absent (voir ci-dessous) | instantané |
| 8 Démo | direct si `ENABLE_DEMO_ACTIONS=1` | message de désactivation |

Limites mesurées : micro-batchs du speed layer de 18 à 46 s pour un déclencheur de 10 s ; retard des fenêtres de 1,6 à 3,5 min ; latence de la démo 77 s (un essai, cible 30 s). Le journal `gdpr_audit_log` n'existe pas : il n'est créé que par `gdpr_right_to_be_forgotten.py`, qui supprime des données (DELETE + VACUUM(0), sans simulation) et n'a pas été exécuté. `gdpr_retention_log` existe (simulation `--dry-run`, rien supprimé).

## Tout relancer en une séquence

```bash
cd "/Users/zakiii/Big Data /BigData"
export MLFLOW_URL=http://localhost:5050        # ou MLFLOW_HOST_PORT=5050 dans .env (5000 = AirPlay)
docker compose up -d postgres kafka minio minio-init spark-master spark-worker mlflow binance-ingestor
docker compose --profile governance up -d marquez-api marquez-web
# un job Spark à la fois : docker exec cs-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
#   --driver-memory 768m --executor-memory 1g --total-executor-cores 2 <script>
# Durées mesurées : bronze_stream_writer ~40 s · bronze_to_silver 50 s · batch_gold_job 45 s · reconcile_gold_view 23 s
#   · build_gold_cube 38 s · sync_gold_to_postgres 20 s · validate_silver_entry 25 s · monitor_pipeline 18-21 s
#   · speed_streaming_job.py --warmup-minutes 60 --checkpoint-suffix <neuf> (continu ; rediriger la sortie dans un fichier)
app/.venv/bin/python src/governance/export_gx_metrics.py   # avec PG_HOST=localhost et les variables du .env
app/.venv/bin/python src/governance/openlineage_emitter.py --marquez-url http://localhost:5001
app/.venv/bin/streamlit run app/main.py
```

À l'arrêt : `docker stop <conteneurs>` (jamais `down -v` ni `volume prune`). L'ingestor écrit en continu : surveiller `df -h /`.

## Dépannage

- **Les vues affichent « AUCUNE DONNÉE »** : source éteinte et pas d'instantané. Allumer la stack ou lancer la capture.
- **Bandeau vert avec « dernière donnée ancienne »** : la source répond mais le speed layer/monitoring n'a rien écrit depuis longtemps. Ce n'est pas du temps réel.
- **MLflow introuvable** : vérifier `MLFLOW_HOST_PORT` (5050) dans `.env` ; Marquez utilise 5001.
- **Postgres refuse le mot de passe** : `.env` doit contenir le mot de passe avec lequel le volume a été créé.
- **Qualité (GX) marquée « aperçu »** : `serving.gx_quality_metrics` ne contient que le jeu `dev_preview` du script de graine, pas un vrai run Great Expectations.
- **Kafka : pas de « retard Bronze »** : il dépend des checkpoints Spark, que l'application ne lit pas.
- **Nom du dossier `views/`** : ne pas le renommer `pages/` (Streamlit l'auto-détecte et contourne `main.py`).
- **Disque** : surveiller `df -h /` ; ne jamais `docker volume prune` ni `docker compose down -v` (données du projet).
