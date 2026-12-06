# Vérification indépendante de la chaîne M2 (rejeu complet)

Exécutée le 2026-12-06 (16:30 à 16:54 UTC) avec `bash scripts/verify_m2_chain.sh`, sur la stack en place (Docker Desktop 8 Go / 4 CPU, un seul job Spark à la fois). Logs bruts : `data/_verif/*.log` (non versionnés), tableau `steps.tsv`. Commit testé : `18b2f46`, plus deux correctifs (§3).

## 1. Tableau de vérification
| # | Étape | Commande (préfixe `docker exec cs-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --driver-memory 768m --executor-memory 1g --total-executor-cores 2`) | Statut | Durée | Résultat clé |
|---|---|---|---|---|---|
| 01 | Tests | `bash scripts/run_tests.sh` | OK | 22 s | 14 passed |
| 02 | Comptes avant | `scripts/check_gold_counts.py` | OK | 36 s | 6 tables, 0 doublon (§2) |
| 03 | Batch Gold | `src/lambda/batch_gold_job.py` | OK | 55 s | 928 588 fenêtres (927 360 klines, 1 228 trades live), watermark 2026-12-03 14:58 |
| 04 | Préparation ML | `src/ml/prepare_training_data.py` | OK | 30 s | 160 épisodes synthétiques générés, 0 ignoré |
| 05 | Entraînement anti-pump | `src/ml/train_pump_dump.py` (`-e GIT_COMMIT`) | **ECHEC** puis OK (05b) | 135 s, puis 224 s | voir §3 ; après correctif : RF PR-AUC 0,568, GBT 0,493 |
| 06 | Entraînement volatilité | `src/ml/train_volatility.py` | OK | 221 s | RF RMSE 0,000609 ; MAE 0,000352 ; R² 0,516 (naïf : 0,000645) |
| 07 | Promotion | `docker exec cs-spark-master python3 src/ml/promote_models.py` | OK | 2 s | aucun challenger ne bat la production (égalité stricte pour le pump) : v1 reste en Production |
| 08 | Speed + démo | `src/lambda/speed_streaming_job.py --warmup-minutes 60 --checkpoint-suffix _verif… --run-seconds 480`, puis `demo_pump_dump.py --duration 100` | OK | 498 s | alerte `Rouge` PEPEUSDT (score 0,97) créée **46 s** après l'injection |
| 09 | Réconciliation | `src/lambda/reconcile_gold_view.py` | OK | 44 s | batch 928 581 lignes, speed 1 652 lignes, coupure 2026-12-03 14:58 |
| 10 | Vérification Lambda | `scripts/verify_lambda_reconciliation.py` | OK | 41 s | 0 doublon ; jonction 1 min ; écart max 1,6e-14 (10 fenêtres communes) |
| 11 | Cube | `src/analytics/build_gold_cube.py` | OK | 69 s | 930 233 faits, 11 668 alertes, 194 393 fenêtres hors échantillon |
| 12 | OLAP | `src/analytics/run_olap_queries.py` | OK | 42 s | 6 requêtes exécutées |
| 13 | Synchro Postgres | `src/analytics/sync_gold_to_postgres.py` | OK | 42 s | dimensions 7 / 2 218 / 3 lignes, faits 930 233 |
| 14 | Comptes après run 1 | `scripts/check_gold_counts.py` | OK | 46 s | 0 doublon |
| 15 | Batch Gold relancé | `src/lambda/batch_gold_job.py` | OK | 85 s | voir §2 |
| 16 | Synchro relancée | `src/analytics/sync_gold_to_postgres.py` | OK | 45 s | voir §2 |
| 17 | Comptes après relance | `scripts/check_gold_counts.py` | OK | 49 s | identiques à l'étape 14 |

Durée totale de la chaîne : 24 min (hors correctif et relance 05b/07b).

## 2. Idempotence (étapes 14 → 17 : batch et synchro relancés)
| Table | Après run 1 | Après relance | Doublons de clé |
|---|---|---|---|
| `gold_market_windows` | 928 588 | 928 588 | 0 |
| `gold_speed_windows` | 1 906 | 1 906 | 0 |
| `gold_market_unified` | 930 233 | 930 233 | 0 |
| `gold_fact_market_windows` | 930 233 | 930 233 | 0 |
| `gold_realtime_alerts` | 23 | 23 | 0 |
| `ml_training_set` | 934 193 | 934 193 | 0 |
| Postgres `analytics.gold_fact_market_windows` | 930 233 | 930 233 | (réécrit par truncate + insert) |

Le MERGE du batch et la copie JDBC sont donc idempotents : rejouer ne change aucun compte. Remarque : les tables dépendantes du speed (`gold_speed_windows`, unifiée, faits) grandissent d'un run à l'autre (928 637 faits à la première exécution du jour, 930 233 ici), car le job speed ajoute des fenêtres ; ce n'est pas un doublon.

## 3. Bugs trouvés et corrigés (fichiers de M2 uniquement)
1. **`train_pump_dump.py`, règle de base** : `int(None)` quand `volume_zscore_30m` est nul. Le jeu de test réel contient 140 lignes sans historique (début de série) avec ce champ nul ; avec les données du jour, la condition `z>3 & achats>0,7` donnait une prédiction NULL. Correctif : `coalesce(..., False)` (feature nulle = règle non déclenchée). L'entraînement des deux modèles s'était terminé avant le plantage (les runs sont `FINISHED`) ; seule la fin du rapport échouait. Relance 05b : OK, métriques identiques (reproductibilité).
2. **`promote_models.py`** : la recherche de candidats ne filtrait pas sur le statut du run. Correctif préventif : `attributes.status = 'FINISHED'`. Aucun run non terminé n'avait en fait été promu (la v2 vient d'un run terminé).

## 4. Constats et limites (mesurés)
- **Latence de l'alerte : 33 s, 31 s, 46 s puis 63 s** selon les essais (deux mesures manuelles : injection notée 14:57:19 → alerte 14:57:52, soit 33 s, et 16:09:16 → 16:09:47, soit 31 s ; une mesure automatique ici : 46 s). Les micro-batchs ont duré 8 à 12 s lors des premiers essais, et 22 à 48 s dans cette vérification (phases `features_score` 7 à 12 s, `bars_merge` 3 à 8 s). La cause de ce ralentissement n'est pas établie : hypothèses non testées = croissance des petits fichiers Delta du speed (pas d'OPTIMIZE) ou charge de la machine. À présenter comme « 31 à 63 s ».
- **Comparaison de promotion non équitable** : le champion est jugé sur sa métrique enregistrée, calculée sur un jeu de test plus ancien (RMSE de volatilité 0,000600 sur l'ancien test, 0,000609 pour le nouveau run sur un test légèrement plus long). Une comparaison rigoureuse réévaluerait le champion sur le même jeu de test. Non modifié (changerait la règle présentée).
- **Version 2 et 3 du modèle pump_dump** : en Staging, PR-AUC identique à la v1 (0,567959), donc non promues.
- **Réconciliation** : l'écart batch/speed n'est mesuré que sur 10 fenêtres communes ; le watermark reste celui du 2026-12-03 tant que le batch n'a pas de nouvelles données Silver.
- **Variations de comptes** : le cube de cette exécution (930 233 faits, 11 668 alertes) diffère de celui des captures (928 637 faits, 11 649 alertes), pris avant les nouvelles fenêtres du speed.

## 5. Pour rejouer
```bash
bash scripts/verify_m2_chain.sh          # chaîne complète ; OUT_DIR=… pour changer le dossier de logs
bash scripts/verify_m2_chain.sh --help
```
