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

## Dépannage

- **Les vues affichent « AUCUNE DONNÉE »** : source éteinte et pas d'instantané. Allumer la stack ou lancer la capture.
- **Bandeau vert avec « dernière donnée ancienne »** : la source répond mais le speed layer/monitoring n'a rien écrit depuis longtemps. Ce n'est pas du temps réel.
- **MLflow introuvable** : vérifier `MLFLOW_HOST_PORT` (5050) dans `.env` ; Marquez utilise 5001.
- **Postgres refuse le mot de passe** : `.env` doit contenir le mot de passe avec lequel le volume a été créé.
- **Qualité (GX) marquée « aperçu »** : `serving.gx_quality_metrics` ne contient que le jeu `dev_preview` du script de graine, pas un vrai run Great Expectations.
- **Kafka : pas de « retard Bronze »** : il dépend des checkpoints Spark, que l'application ne lit pas.
- **Nom du dossier `views/`** : ne pas le renommer `pages/` (Streamlit l'auto-détecte et contourne `main.py`).
- **Disque** : surveiller `df -h /` ; ne jamais `docker volume prune` ni `docker compose down -v` (données du projet).
