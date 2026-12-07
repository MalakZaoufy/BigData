# Compte rendu M2 : matière brute

Ce document rassemble les faits pour rédiger le compte rendu complet. Rien n'y est inventé : une information manquante est notée « à confirmer ». Les chiffres sont dans `docs/m2_metrics_source.md`.

## 1. Contexte, rôle et périmètre

Projet CryptoSentinel (EMSI, Big Data), architecture Lambda et médaillon, Delta Lake sur MinIO, Spark 3.5.3, Kafka, Postgres, MLflow, le tout dans Docker Compose sur un Mac limité à environ 8 Go de RAM et 4 CPU pour Docker. Échéance du projet : 13/12/2026. Rôle de M2 (Zakaria) : couche Gold, Batch et Speed Layers, réconciliation, modèles ML avec MLflow, cube OLAP et synchronisation vers Postgres. M1 fournit l'ingestion, le Bronze et le Silver ; M3 fournit l'orchestration (Airflow) et les tableaux de bord (Superset, Grafana). Dépôt : https://github.com/MalakZaoufy/BigData.git ; branche de travail `feat/m2-analytics-ml`. Répartition exacte des tâches entre les trois membres : à confirmer.

## 2. Chronologie (extraite de `git log`, 38 commits depuis `origin/malakzaoufy`)

| Commit | Date | Résumé |
|---|---|---|
| b947046 | 2026-12-03 10:40 | fix(infra): build MinIO from source (official images/binaries removed) |
| bd9a83c | 2026-12-03 10:40 | fix(infra): drop redundant apt-get curl install in Spark image |
| 09d3feb | 2026-12-03 10:40 | fix(infra): make postgres init script executable (mode 755) |
| e3346f7 | 2026-12-03 10:40 | fix(infra): make MLflow host port configurable (macOS AirPlay uses 5000) |
| ff692cb | 2026-12-03 10:46 | fix(infra): expose MLflow tracking and MinIO credentials to Spark containers |
| fab9f55 | 2026-12-03 10:49 | fix(ingestion): use integer acks=1 so Kafka producer actually delivers |
| f0dc704 | 2026-12-03 10:54 | docs(infra): PR message for M1 infra fixes |
| f192311 | 2026-12-03 10:54 | docs(m2-progress): step 0-1 progress log |
| c60d892 | 2026-12-03 10:56 | feat(infra): mount tests/ and sql/ into Spark containers |
| 02582a9 | 2026-12-03 10:57 | feat(m2-features): shared feature engine (trades->bars, densify, compute_features) + tests |
| 7764335 | 2026-12-03 11:00 | feat(m2-batch): Lambda batch layer, master dataset -> gold_market_windows (MERGE) |
| bd5b29c | 2026-12-03 11:03 | feat(m2-ml): labeling module (future used only for labels) + tests |
| 898a7e2 | 2026-12-03 11:05 | feat(m2-ml): prepare_training_data (labels, synthetic episodes, strict chronological split) |
| d287144 | 2026-12-03 11:31 | feat(m2-ml): train pump&dump (GBT vs RF, chronological CV, MLflow), volatility, model promotion |
| cc233e1 | 2026-12-03 11:47 | docs(m2-progress): steps 2-4 |
| de70491 | 2026-12-03 11:48 | feat(infra): pass POSTGRES_USER/PASSWORD to Spark containers (JDBC serving layer) |
| 712507a | 2026-12-03 14:27 | feat(m2-speed): speed layer (foreachBatch), reconciliation view, verification script; fix model logging in cluster |
| 305f030 | 2026-12-03 14:28 | feat(m2-analytics): star schema builder, OLAP queries (CUBE/ROLLUP/GROUPING SETS), Postgres sync |
| 97cf223 | 2026-12-03 14:58 | feat(m2-speed): per-phase timing, realistic pump demo script |
| c49b434 | 2026-12-03 15:07 | fix(m2-reconcile): relative tolerance in batch/speed comparison |
| e678772 | 2026-12-03 15:10 | fix(m2-analytics): OLAP queries compatible with Spark GROUPING resolution |
| 34335bf | 2026-12-03 15:11 | docs(m2-contract): Gold layer contract for Member 3 (exact columns) |
| 4e8bcd9 | 2026-12-03 15:11 | docs(m2-runbook): exact commands, runtimes, demo, pitfalls |
| 8437c51 | 2026-12-03 15:11 | docs(m2): ML/Lambda README section, report notes |
| c6d867a | 2026-12-03 15:12 | docs(m2-progress): steps 4bis-7 and oral training recap |
| 975ff2d | 2026-12-06 16:17 | fix(m2-analytics): Q1 CUBE shows totals and subtotals first |
| ca0709a | 2026-12-06 16:17 | docs(m2): add demo screenshots and captions |
| 18b2f46 | 2026-12-06 16:26 | docs(m2): add status and handover notes |
| 50e4ecc | 2026-12-06 17:00 | fix(m2-ml): null-safe rule baseline, FINISHED-only promotion; add verification scripts |
| e9bf740 | 2026-12-06 17:00 | docs(m2): independent verification report; latency stated as 31-46 s |
| 60f92ba | 2026-12-06 17:30 | refactor(m2): central config, CLI args for every script, French docstrings, dead code removed |
| 29276f5 | 2026-12-06 17:31 | docs(m2): add PR description |
| e49e3b7 | 2026-12-06 17:35 | docs(m2): M3 integration guide (Airflow, Superset, Grafana, lineage) |
| d8e6bf3 | 2026-12-06 22:40 | fix(m2): PostgreSQL JDBC options, idempotent DDL, closed connections, single-pass cube stats, lint clean |
| 6db2a0e | 2026-12-06 22:42 | docs(m2): metrics source table, automatic doc/name consistency check |
| f41dfab | 2026-12-06 22:43 | docs(m2): align baseline numbers with their sources |
| 7d436a5 | 2026-12-06 22:45 | docs(m2): report sections 3, 4 and 7 |
| c3598b8 | 2026-12-06 22:46 | docs(m2): defense slides, demo script and Q&A |

Constat : le travail de construction (étapes 0 à 7) est daté du 2026-12-03 ; le 2026-12-06 sert à la vérification indépendante, aux captures, à la refonte du code (configuration, CLI, lint), aux correctifs et à la rédaction.

## 3. Les étapes de M2

**Étape 0 : environnement et rejeu du Silver.** Objectif : une stack qui tourne et un Silver exploitable. Fichiers : `docker-compose.yml`, `docker/*`, `docs/pr_m1_infra.md`, `docs/m2_progress.md`. Choix : MinIO compilé depuis les sources, les images et binaires officiels n'étant plus disponibles (alternatives écartées : images officielles ; choix validé par l'utilisateur). Problèmes et solutions : script d'initialisation Postgres non exécutable (mode 755), image Spark avec `apt-get curl` redondant, port MLflow 5000 pris par AirPlay sur macOS (port hôte 5001), producteur Kafka avec `acks` non entier (`acks=1`), identifiants MLflow et MinIO à exposer aux conteneurs Spark. Résultat : historique chargé (21 CSV, 927 360 lignes de bougies d'après `docs/m2_progress.md`).

**Étape 1 : moteur de features.** Objectif : une seule logique pour le batch et le streaming. Fichiers : `src/common/features_engine.py`, `tests/test_features_engine.py`. Choix : fenêtres basées sur le temps plutôt que sur les lignes (alternative écartée : `rowsBetween`, qui décale les rendements quand une minute manque), comblement des trous, valeurs bornées pour le z-score. Résultat : 11 features, 10 tests.

**Étape 2 : Batch Layer.** Fichiers : `src/lambda/batch_gold_job.py`. Choix : MERGE sur `(symbol, window_start)` pour l'idempotence, table de watermark. Résultat mesuré : `gold_market_windows` 928 588 lignes, 0 doublon, identique après deux lancements.

**Étape 3 : jeu d'entraînement et ML.** Fichiers : `src/ml/labeling.py`, `prepare_training_data.py`, `train_pump_dump.py`, `train_volatility.py`, `promote_models.py`. Choix : seuils de label calibrés (les seuils de manuel donnaient 4 épisodes), épisodes synthétiques, découpage chronologique avec embargo, PR-AUC comme métrique, Random Forest retenu sur le test. Alternatives écartées : découpage aléatoire (fuite de données), accuracy. Problèmes : très peu de positifs réels (39), `mlflow.spark.log_model` en cluster (solution : `dfs_tmpdir` sur s3a et système de fichiers par défaut s3a), erreur « RDD is empty », `int(None)` dans la règle de base (correction par `coalesce`). Résultat : voir `docs/m2_metrics_source.md` §1 et §2.

**Étape 4 : Speed Layer et réconciliation.** Fichiers : `src/lambda/speed_streaming_job.py`, `reconcile_gold_view.py`, `src/ml/registry_loader.py`, `scripts/verify_lambda_reconciliation.py`. Choix : `foreachBatch` avec tampon de trades (les fonctions de fenêtrage ne sont pas supportées en streaming pur), vue temporaire plutôt que persistante (pas de metastore Hive dans la stack), chargement des modèles via MinIO. Problèmes : exécuteur perdu lors d'un essai de latence (maître à 1,497 / 1,5 Go), quatre essais de latence invalides (arriéré Kafka sur un ancien checkpoint, machine chargée, warm-up trop court, exécuteur perdu), comparaison de flottants (tolérance relative). Résultat : latence 31 à 63 s ; écart de features 1,588e-14 sur 10 fenêtres.

**Étape 5 : cube OLAP et Postgres.** Fichiers : `src/analytics/*`, `sql/analytics_cube_queries.sql`, `scripts/init_analytics_db.sh`. Choix : JDBC vers Postgres plutôt qu'un Spark Thrift Server (environ 1 Go de RAM de plus pour un service permanent ; coût : donnée dupliquée). Problème : `GROUPING()` refusé dans `ORDER BY` ou `HAVING` avec colonnes qualifiées (solution : indicateurs dans le `SELECT`, filtre dans une requête englobante). Résultat : 930 485 faits, 6 requêtes.

**Étape 6 : documentation et captures.** Fichiers : `docs/m2_runbook.md`, `m2_ml_lambda_readme.md`, `data_contracts.md` §5, `docs/screenshots/`. Résultat : 7 captures prises avec Playwright sur la stack réelle (problèmes : sélecteurs MinIO et MLflow ; la page de comparaison MLflow plante sur l'expérience de volatilité, d'où la page d'un run).

**Étape 8 : surveillance (ajoutée le 2026-12-06).** Objectif : savoir quand le pipeline se dégrade. Fichiers : `src/observability/`, `src/common/jdbc_utils.py`, `docs/m2_surveillance.md`. Choix : relevés écrits dans Postgres lus par Grafana, sans service supplémentaire (alternative écartée : Prometheus et exporteurs, plus de RAM et fichiers de M3) ; PSI pour la dérive. Constats : `serving.latest_windows` vide après un arrêt du job (corrigé par un remplacement atomique en transaction), délais d'alerte faussés par les rejeux (filtrés), batch en retard de 80 h, dérive forte des features de cause non établie. Limite : un relevé utilise Spark et ne peut pas tourner pendant un autre job.

**Étape 7 : vérification indépendante et qualité.** Fichiers : `scripts/verify_m2_chain.sh`, `scripts/check_gold_counts.py`, `docs/m2_verification.md`, `docs/verification_logs/`. Résultats : 17 étapes sur 17 OK, idempotence prouvée, 20 tests, lint propre. Corrections : latence annoncée d'abord à 31 s puis corrigée en intervalle (la première mesure d'alerte « après 1 s » venait d'une ancienne alerte rejouée, artefact écarté) ; synchro Postgres 39 s → 23 s avec `reWriteBatchedInserts` ; import manquant dans `registry_loader.py` trouvé par le lint.

## 4. Résultats chiffrés

Tous dans `docs/m2_metrics_source.md` (modèles, comptes Gold, réconciliation, latence, temps de synchro).

## 5. État de livraison

- **Push et PR** : non faits. Le compte GitHub ZAKii4 n'a pas les droits d'écriture sur `MalakZaoufy/BigData` (réponse de l'API : `push: false`), d'où le 403. Deux options : devenir collaborateur, ou fork puis PR. Choix de l'utilisateur en attente. Description de PR prête : `docs/pr_m2_analytics_ml.md`.
- **Intégration M3** : guide écrit (`docs/m2_integration_m3.md`) ; rien n'est câblé dans `dags/` ni `dashboards/` (hors périmètre M2). `docs/data_contracts.md` §5 ne décrit pas encore `serving.*` ni `analytics.*` : à compléter avec l'accord de l'utilisateur.
- **Rapport, slides, démo** : sections 3, 4, 7 du rapport, slides 7 à 9, script de démo et questions écrits.
- **Reste** : pourcentages de contribution (à remplir par l'équipe), relecture par l'équipe, validation de la démo sur la machine de soutenance.

## 6. Limites et perspectives

Voir `docs/rapport/section7_limites_perspectives.md` : latence 31 à 63 s, 8 Go de RAM, carnet d'ordres seulement en direct, trois mois d'historique, labels heuristiques, 9 positifs réels en test, positifs d'entraînement à 84,1 % synthétiques, validation croisée non glissante, comparaison de promotion non équitable, preuve de réconciliation sur 10 fenêtres, aucun lineage. Perspectives : latence (regroupement des écritures, Flink ou Kafka Streams), feature store, plus d'historique, labels plus solides, walk-forward, surveillance de dérive.

## 7. Fichiers produits

| Fichier | Description |
|---|---|
| `src/common/features_engine.py` | Moteur de features partagé : trades vers barres d'une minute, comblement des trous, 11 features. |
| `src/common/config.py` | Chemins S3A, URI MLflow, Kafka, JDBC lus dans l'environnement (valeurs par défaut). |
| `src/lambda/batch_gold_job.py` | Batch Layer : Silver vers `gold_market_windows` (MERGE idempotent) et watermark. |
| `src/lambda/speed_streaming_job.py` | Speed Layer en `foreachBatch` : features, scores, alertes, copie vers Postgres. |
| `src/lambda/reconcile_gold_view.py` | Vue unifiée batch avant watermark, speed après. |
| `src/ml/labeling.py` | Labels pump & dump et cible de volatilité (seul endroit qui regarde le futur). |
| `src/ml/prepare_training_data.py` | Jeu d'entraînement, épisodes synthétiques, découpage chronologique avec embargo. |
| `src/ml/train_pump_dump.py` | Entraînement GBT et Random Forest, validation croisée chronologique, MLflow. |
| `src/ml/train_volatility.py` | Prédiction de volatilité à 5 min (naïf, linéaire, GBT, Random Forest). |
| `src/ml/promote_models.py` | Enregistrement au Registry et promotion en Production seulement si meilleur. |
| `src/ml/registry_loader.py` | Chargement d'un modèle Production dans un cluster multi-conteneurs (via MinIO). |
| `src/ml/ml_utils.py` | Utilitaires MLflow, versions des données, graphiques d'importance. |
| `src/analytics/build_gold_cube.py` | Étoile Gold (3 dimensions, faits) et scoring de l'historique. |
| `src/analytics/run_olap_queries.py` | Exécute et affiche les six requêtes OLAP. |
| `src/analytics/sync_gold_to_postgres.py` | Copie l'étoile vers Postgres (JDBC) pour Superset et Grafana. |
| `sql/analytics_cube_queries.sql` | Six requêtes CUBE, ROLLUP, GROUPING SETS, fenêtrage. |
| `tests/test_features_engine.py` | 10 tests du moteur de features. |
| `tests/test_labeling.py` | 4 tests : le futur ne sert qu'aux labels. |
| `tests/test_analytics_sync.py` | 6 tests : connexions fermées, DDL idempotents, option JDBC PostgreSQL, configuration. |
| `scripts/verify_m2_chain.sh` | Rejoue la chaîne complète en 17 étapes chronométrées. |
| `scripts/capture_verification_logs.sh` | Rejoue les scripts et sauvegarde les sorties dans `docs/verification_logs/`. |
| `scripts/verify_lambda_reconciliation.py` | Contrôle doublons, continuité et écart de features batch/speed. |
| `scripts/check_gold_counts.py` | Comptes et doublons des tables Gold. |
| `scripts/check_doc_consistency.py` | Vérifie que les noms cités dans la documentation existent. |
| `scripts/dump_gold_schemas.py` | Exporte les colonnes des tables Delta pour ce contrôle. |
| `scripts/demo_pump_dump.py` | Pump simulé au prix réel, pour la démo. |
| `scripts/init_analytics_db.sh` | Crée la base `analytics_db` et les schémas `serving`, `analytics`. |
| `scripts/run_tests.sh`, `scripts/run_lint.sh`, `scripts/ruff.toml` | Tests pytest et lint ruff dans le conteneur Spark (sans modifier l'image). |
| `scripts/setup_ml_deps.sh` | Installe matplotlib hors image pour les graphiques MLflow. |
| `docs/m2_runbook.md` | Commandes exactes, durées, démo, pièges. |
| `docs/m2_status.md` | État d'avancement et reprise. |
| `docs/m2_progress.md` | Journal détaillé des étapes 0 à 7. |
| `docs/m2_verification.md` | Rapport de vérification indépendante. |
| `docs/m2_ml_lambda_readme.md` | Section ML/Lambda avec captures légendées. |
| `docs/m2_metrics_source.md` | Chaque chiffre cité avec sa source. |
| `src/observability/monitor_pipeline.py`, `checks.py` | Surveillance : 26 contrôles par relevé, enregistrés dans `serving.monitoring_*`. |
| `src/common/jdbc_utils.py` | DDL idempotents et transactions JDBC (rafraîchissement atomique de `serving.*`). |
| `tests/test_observability.py` | 10 tests de surveillance. |
| `scripts/capture_monitoring_logs.sh` | Rejoue la surveillance deux fois et sauvegarde la preuve. |
| `docs/m2_surveillance.md` | Surveillance : contrôles, seuils, requêtes Grafana, constats. |
| `docs/m2_integration_m3.md` | Guide Airflow, Superset, Grafana, lineage pour M3. |
| `docs/pr_m2_analytics_ml.md`, `docs/pr_m1_infra.md` | Descriptions de PR (M2 ; correctifs d'infrastructure). |
| `docs/data_contracts.md` | Contrat de données, section 5 Gold (commit `34335bf`). |
| `docs/rapport/section3_architecture_lambda.md`, `section4_analytics_ml.md`, `section7_limites_perspectives.md` | Sections du rapport. |
| `docs/soutenance/slides_m2.md`, `demo_m2.md`, `questions_reponses_m2.md` | Slides 7 à 9, script de démo, questions du jury. |
| `docs/contribution_m2.md` | Fiche de contribution. |
| `docs/screenshots/` | 7 captures (MLflow, Spark UI, alerte, réconciliation, cube, MinIO) et sorties texte. |
| `docs/verification_logs/` | Sorties brutes des exécutions du 2026-12-06 (28 fichiers). |
| `docs/patches/speed_reorder_unverified.patch` | Réorganisation du Speed Layer essayée, non retenue (non vérifiée). |
| `.env.example`, `docker-compose.yml`, `docker/*`, `services/binance_ingestor/ingestor.py` | Fichiers M1 modifiés pour faire tourner M2 (port MLflow, MinIO compilé, identifiants Postgres, `acks=1`) : à relire par M1. |
