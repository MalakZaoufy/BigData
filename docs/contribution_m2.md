# Fiche de contribution : Membre 2 (Analytics, Lambda, ML)

Rôle : couche Gold, architecture Lambda (batch, speed, réconciliation), machine learning avec MLflow, cube OLAP. Branche `feat/m2-analytics-ml`. Les chiffres sont issus de `git diff --numstat origin/malakzaoufy..HEAD` (lignes ajoutées).

## Livrables et modules

| Livrable | Fichiers | Lignes ajoutées |
|---|---|---|
| Moteur de features et configuration | `src/common/` | 298 |
| Batch, Speed, réconciliation | `src/lambda/` | 507 |
| ML (étiquetage, entraînement, Registry, promotion) | `src/ml/` | 939 |
| Étoile Gold, OLAP, synchro Postgres | `src/analytics/`, `sql/analytics_cube_queries.sql` | 280 + 107 |
| Tests (30) | `tests/` | 459 |
| Scripts de vérification, démo, lint | `scripts/` | 554 |
| Documentation, rapport, soutenance, logs | `docs/` | 2 332 |
| Infrastructure utile à M2 (à relire par M1) | `docker-compose.yml`, `docker/`, `services/binance_ingestor/ingestor.py` | +46 / −7 |

## Difficultés résolues
- **Fonctions de fenêtrage en streaming** : Structured Streaming refuse les fenêtres non temporelles ; solution `foreachBatch` avec tampon de trades et recalcul des minutes touchées, en réutilisant le code du batch.
- **Trous dans les séries** : fenêtres basées sur le temps (`rangeBetween` en secondes) et non sur les lignes, pour qu'une minute manquante ne décale pas les rendements.
- **Latence** : mesurée à 31 à 63 s sur 4 essais (cible 30 s non atteinte), avec journalisation du temps par phase ; cause non établie, pistes dans la section 7 du rapport.
- **RAM (8 Go)** : jobs Spark séquentiels à 768 Mo / 1 Go, échantillonnage du train de volatilité, modèles chargés depuis MinIO pour un cluster multi-conteneurs.
- **Qualité** : bug d'import détecté par le lint, option JDBC MySQL remplacée par l'option PostgreSQL (synchro 39 s → 23 s), idempotence prouvée sur tous les jobs d'écriture.

## Part de contribution (à valider)
Je ne connais pas le travail des autres membres : les pourcentages restent à remplir par l'équipe.

| Livrable | Contribution de M2 |
|---|---|
| Couche Gold batch et Speed | à valider |
| Modèles ML et MLflow | à valider |
| Cube OLAP et synchro Postgres | à valider |
| Documentation M2, rapport, soutenance | à valider |

## Liste des commits (`git log`, du plus ancien au plus récent, depuis `origin/malakzaoufy`)

- `b947046` 2026-12-03 : fix(infra): build MinIO from source (official images/binaries removed)
- `bd9a83c` 2026-12-03 : fix(infra): drop redundant apt-get curl install in Spark image
- `09d3feb` 2026-12-03 : fix(infra): make postgres init script executable (mode 755)
- `e3346f7` 2026-12-03 : fix(infra): make MLflow host port configurable (macOS AirPlay uses 5000)
- `ff692cb` 2026-12-03 : fix(infra): expose MLflow tracking and MinIO credentials to Spark containers
- `fab9f55` 2026-12-03 : fix(ingestion): use integer acks=1 so Kafka producer actually delivers
- `f0dc704` 2026-12-03 : docs(infra): PR message for M1 infra fixes
- `f192311` 2026-12-03 : docs(m2-progress): step 0-1 progress log
- `c60d892` 2026-12-03 : feat(infra): mount tests/ and sql/ into Spark containers
- `02582a9` 2026-12-03 : feat(m2-features): shared feature engine (trades->bars, densify, compute_features) + tests
- `7764335` 2026-12-03 : feat(m2-batch): Lambda batch layer, master dataset -> gold_market_windows (MERGE)
- `bd5b29c` 2026-12-03 : feat(m2-ml): labeling module (future used only for labels) + tests
- `898a7e2` 2026-12-03 : feat(m2-ml): prepare_training_data (labels, synthetic episodes, strict chronological split)
- `d287144` 2026-12-03 : feat(m2-ml): train pump&dump (GBT vs RF, chronological CV, MLflow), volatility, model promotion
- `cc233e1` 2026-12-03 : docs(m2-progress): steps 2-4
- `de70491` 2026-12-03 : feat(infra): pass POSTGRES_USER/PASSWORD to Spark containers (JDBC serving layer)
- `712507a` 2026-12-03 : feat(m2-speed): speed layer (foreachBatch), reconciliation view, verification script; fix model logging in cluster
- `305f030` 2026-12-03 : feat(m2-analytics): star schema builder, OLAP queries (CUBE/ROLLUP/GROUPING SETS), Postgres sync
- `97cf223` 2026-12-03 : feat(m2-speed): per-phase timing, realistic pump demo script
- `c49b434` 2026-12-03 : fix(m2-reconcile): relative tolerance in batch/speed comparison
- `e678772` 2026-12-03 : fix(m2-analytics): OLAP queries compatible with Spark GROUPING resolution
- `34335bf` 2026-12-03 : docs(m2-contract): Gold layer contract for Member 3 (exact columns)
- `4e8bcd9` 2026-12-03 : docs(m2-runbook): exact commands, runtimes, demo, pitfalls
- `8437c51` 2026-12-03 : docs(m2): ML/Lambda README section, report notes
- `c6d867a` 2026-12-03 : docs(m2-progress): steps 4bis-7 and oral training recap
- `975ff2d` 2026-12-06 : fix(m2-analytics): Q1 CUBE shows totals and subtotals first
- `ca0709a` 2026-12-06 : docs(m2): add demo screenshots and captions
- `18b2f46` 2026-12-06 : docs(m2): add status and handover notes
- `50e4ecc` 2026-12-06 : fix(m2-ml): null-safe rule baseline, FINISHED-only promotion; add verification scripts
- `e9bf740` 2026-12-06 : docs(m2): independent verification report; latency stated as 31-46 s
- `60f92ba` 2026-12-06 : refactor(m2): central config, CLI args for every script, French docstrings, dead code removed
- `29276f5` 2026-12-06 : docs(m2): add PR description
- `e49e3b7` 2026-12-06 : docs(m2): M3 integration guide (Airflow, Superset, Grafana, lineage)
- `d8e6bf3` 2026-12-06 : fix(m2): PostgreSQL JDBC options, idempotent DDL, closed connections, single-pass cube stats, lint clean
- `6db2a0e` 2026-12-06 : docs(m2): metrics source table, automatic doc/name consistency check
- `f41dfab` 2026-12-06 : docs(m2): align baseline numbers with their sources
- `7d436a5` 2026-12-06 : docs(m2): report sections 3, 4 and 7
- `c3598b8` 2026-12-06 : docs(m2): defense slides, demo script and Q&A
