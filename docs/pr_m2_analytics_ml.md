# PR – M2 : Analytics, Lambda (batch + speed), ML, cube OLAP

## Contenu
- `src/common/` : moteur de features partagé batch/speed (`features_engine.py`) et configuration par variables d'environnement.
- `src/lambda/` : Batch Layer (`batch_gold_job.py`), Speed Layer (`speed_streaming_job.py`, foreachBatch), réconciliation (`reconcile_gold_view.py`).
- `src/ml/` : étiquetage sans fuite, jeu d'entraînement, GBT/RandomForest (pump & dump), régression de volatilité, MLflow Registry et promotion automatique.
- `src/analytics/` + `sql/analytics_cube_queries.sql` : étoile Gold, 6 requêtes OLAP (CUBE, ROLLUP, GROUPING SETS), synchro vers Postgres (`analytics.*`).
- `src/observability/` : surveillance (fraîcheur, délai d'alerte, retard du batch, PSI, âge des modèles) écrite dans `serving.monitoring_*` ; voir `docs/m2_surveillance.md`.
- `scripts/` : vérification de bout en bout (`verify_m2_chain.sh`), contrôle de réconciliation, démo pump & dump. `tests/` : 30 tests.
- `docs/` : runbook, vérification indépendante, contrats de données (§5 Gold), captures.

## Lancer
`bash scripts/run_tests.sh` puis `bash scripts/verify_m2_chain.sh` (rejoue toute la chaîne, 17 étapes, ~25 min). Détail : `docs/m2_runbook.md`.

## Dépendances
Stack Docker existante (MinIO, Kafka, Postgres, Spark, MLflow). Modifications de fichiers M1 limitées à l'infrastructure nécessaire à M2 (`docker-compose.yml`, `docker/*`, `services/binance_ingestor/ingestor.py`) : à relire par M1.

## À câbler par M3
Tâches Airflow (reconcile, cube, entraînement, promotion, synchro Postgres) et tableaux de bord Superset/Grafana sur `analytics.*` et `serving.*` : voir `docs/m2_integration_m3.md` (tâche suivante).

## Limites connues
Latence de l'alerte mesurée 31 à 63 s (cible 30 s non atteinte) ; labels heuristiques ; historique d'environ 3 mois. Voir `docs/m2_verification.md`.
