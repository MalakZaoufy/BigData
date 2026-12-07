# Sources des chiffres de M2

Règle : tout chiffre cité dans le rapport, les slides ou le readme figure ici avec sa source exacte. Les « logs » sont dans `docs/verification_logs/` (exécution du 2026-12-06, script `scripts/capture_verification_logs.sh`). Les run_id MLflow se lisent sur http://localhost:5001 ; valeurs relues par l'API MLflow le 2026-12-06.

## 1. Modèle pump & dump (expérience `cryptosentinel-pump-dump`)

Version Production : `cryptosentinel_pump_dump` v1, run `1430bc7c85834c4b9aa5473b0c7914ea`, random_forest, commit `de70491`. Les runs v2 à v5 (même modèle, commits plus récents) donnent la même PR-AUC : l'entraînement est déterministe. Le run Production a été évalué sur 192 930 fenêtres de test (`test_all_n`), les suivants sur 194 018 : le test s'est allongé avec les nouvelles données.

| Chiffre | Valeur | Source exacte |
|---|---|---|
| PR-AUC test, tous (réels + synthétiques), random_forest | 0,567959 | MLflow run `8ca0d4511a13421491007d261326c70a`, métrique `pr_auc` ; log `train_pump_dump.txt` ; identique sur le run Production `1430bc7c…` |
| PR-AUC validation croisée, random_forest | 0,683235 | même run, `cv_pr_auc` |
| PR-AUC test, tous, GBT | 0,492623 | run `431651a23deb4a9aa8f935b637c29fae`, `pr_auc` |
| PR-AUC validation croisée, GBT | 0,724908 | même run, `cv_pr_auc` |
| PR-AUC test, positifs réels seulement, RF / GBT | 0,270715 / 0,289828 | `test_real_pr_auc` des deux runs ci-dessus |
| Taille du test | 194 018 fenêtres, dont 65 positives (9 réelles + 56 synthétiques) | `test_all_n`, `test_all_n_pos`, `test_real_n_pos` du run `8ca0d451…` (la différence 65 − 9 = 56 est calculée) |
| F1, tous (RF) | 0,537815 | `test_all_f1`, run `8ca0d451…` |
| Précision / rappel, tous (RF) | 0,369942 / 0,984615 | `test_all_precision`, `test_all_recall` |
| F1, réels (RF) | 0,228571 | `test_real_f1` |
| Précision / rappel, réels (RF) | 0,131148 / 0,888889 | `test_real_precision`, `test_real_recall` (9 positifs réels : 8 trouvés, 53 fausses alertes) |
| Faux positifs réels (RF) | 53 sur 192 538 fenêtres réelles | `test_real_fp`, `test_real_n` |
| Règle de base (z>3 et achats>0,7), test réel | précision 0, rappel 0, 2 369 alertes | log `train_pump_dump.txt` (« Règle de base ») |
| Épisodes synthétiques | 160 générés, 206 fenêtres positives synthétiques pour 39 réelles (84,1 % de positifs synthétiques) | log `prepare_training_data.txt` |
| Seuils du label | rendement +1,5 %, z-volume 3, baisse −1 %, horizon 15 min | log `prepare_training_data.txt` (`[INFO] seuils label`) |
| Coupure train/test | 2026-10-13 00:00 UTC | logs `prepare_training_data.txt` et `build_gold_cube.txt` |

Lecture honnête : avec 9 positifs réels seulement dans le test, la précision réelle (13 %) et la PR-AUC réelle (0,27) sont des estimations très fragiles. La PR-AUC « tous » est portée en grande partie par les épisodes synthétiques.

## 2. Modèle de volatilité (expérience `cryptosentinel-volatility`)

Version Production : `cryptosentinel_volatility` v1, run `856da0a7b9b34dd8a61a18596f123e74`, random_forest, commit `305f030`. Entraîné sur un jeu de test plus court que les runs du 2026-12-06 : les deux séries ne sont pas strictement comparables.

| Chiffre | Valeur | Source exacte |
|---|---|---|
| RMSE test, Production (v1) | 0,000600 | run `856da0a7…`, `rmse` |
| RMSE de la persistance naïve (même run) | 0,000637 | même run, `naive_persistence_rmse` |
| R² test, Production | 0,523470 | même run, `test_r2` |
| RMSE test, rejeu du 2026-12-06 : naïve / linéaire / GBT / RF | 0,000645 / 0,000614 / 0,000611 / 0,000609 | log `train_volatility.txt` ; runs `de21964ff96949f7b1a805e1fb4a73bf` (linéaire), `efc7889c8b2b4a44b1aa5412bd14736e` (GBT), `76683dfe38b44b23ac18b39512c3e5c2` (RF) |
| R² du rejeu (RF) | 0,516419 | run `76683dfe…`, `test_r2` |
| R² de la persistance naïve (rejeu) | 0,456 | log `train_volatility.txt` ; le R² naïf du moment de la mise en Production n'est pas conservé : à confirmer |
| RMSE de la régression linéaire, mise en Production | 0,000606 | run `facd364a…` (commit `305f030`, même expérience que la v1) |
| RMSE par catégorie (RF, rejeu) | Large Cap 0,000332 ; Altcoin 0,000416 ; Memecoin 0,000822 | run `76683dfe…`, `test_rmse_*` |
| Promotion | le RF du rejeu (0,000609) n'a pas battu la Production (0,000600) sur sa métrique enregistrée | log `promote_models.txt` ; limite de comparabilité : voir ci-dessus |

## 3. Registry et promotion

| Chiffre | Valeur | Source exacte |
|---|---|---|
| Versions pump_dump | v1 Production ; v2 à v5 Staging | log `promote_models.txt` (« Registry après lancement 2 ») |
| Versions volatility | v1 Production seulement | idem |
| Idempotence de la promotion | 2e lancement : aucune nouvelle version (v5 reste la dernière) | log `promote_models.txt` |

## 4. Données Gold et idempotence

| Chiffre | Valeur | Source exacte |
|---|---|---|
| `gold_market_windows` (batch) | 928 588 lignes, 0 doublon | log `batch_gold_job.txt`, avant et après deux lancements : identiques |
| `gold_speed_windows` | 2 158 lignes, 0 doublon | idem |
| `gold_market_unified` | 930 485 lignes, 0 doublon | idem |
| `gold_fact_market_windows` | 930 485 lignes, 0 doublon | logs `build_gold_cube.txt` (deux lancements identiques) |
| Faits par niveau de risque | Normal 872 796 ; Volatilité élevée 46 017 ; Pump & Dump 11 672 | log `build_gold_cube.txt` (`[CUBE] risk_key=…`) |
| Alertes du cube / fenêtres hors échantillon | 11 672 / 194 645 | idem |
| Postgres après synchro | 930 485 faits, 0 doublon, 4 index ; identique après le 2e lancement | log `sync_gold_to_postgres.txt` |
| Temps de synchro avant correction JDBC | 38,9 s et 39,1 s (930 485 faits) | `data/_verif2/13_sync_postgres.log` et `16_sync_rerun.log` (non versionnés) ; résumé dans `docs/verification_logs/chain_etapes.tsv` (41 s et 42 s de durée totale) |
| Temps de synchro après correction JDBC | 22,8 s et 23,1 s | log `sync_gold_to_postgres.txt` |
| Tests / lint | 20 tests au moment de la capture (30 ensuite, avec la surveillance) ; `ruff check` sans erreur | logs `pytest.txt`, `lint.txt` |

Les valeurs plus anciennes qui subsistent dans `m2_progress.md`, `m2_status.md`, `m2_ml_lambda_readme.md` (927 360 ; 927 374 ; 928 637 faits et 11 649 alertes ; 930 233 faits et 11 668 alertes) sont des états antérieurs de la couche Gold, relevés à la date de chaque capture. Pourquoi les comptes ont évolué entre ces dates : à confirmer (probablement les nouvelles fenêtres du Speed Layer et du Silver ; non vérifié ligne à ligne).

## 5. Réconciliation Lambda

| Chiffre | Valeur | Source exacte |
|---|---|---|
| Watermark du dernier batch | 2026-12-03 14:58:00 | logs `reconcile_gold_view.txt`, `verify_lambda_reconciliation.txt` |
| Lignes batch / speed dans la vue unifiée | 928 581 / 1 904 | log `reconcile_gold_view.txt` |
| Doublons sur (symbol, window_start) | 0 | log `verify_lambda_reconciliation.txt` |
| Trou à la jonction batch → speed | aucun symbole au-delà de 31 min | idem |
| Écart relatif maximal des features batch vs speed | 1,588e-14, sur 10 fenêtres communes seulement (échantillon réduit : la preuve est faible statistiquement) | idem (ligne « fenêtres comparées : 10 ») |

## 6. Latence de l'alerte Rouge

| Mesure | Valeur | Source |
|---|---|---|
| 1re mesure manuelle | 33 s | `docs/m2_verification.md` (injection 14:57:19, alerte 14:57:52) |
| 2e mesure manuelle | 31 s | `docs/m2_verification.md` (injection 16:09:16, alerte 16:09:47) |
| 3e mesure (script) | 46 s | `docs/m2_verification.md` |
| 4e mesure (script, chaîne complète) | 63 s, score 0,97, niveau Rouge | `docs/verification_logs/chain_latence.txt` |
| Intervalle retenu | 31 à 63 s ; la cible de 30 s n'est pas atteinte | synthèse des 4 mesures |
| Micro-batchs du rejeu de 150 s | 13,6 à 48,5 s (le premier, de 40 000 trades, dure 48,5 s ; les suivants 13,6 à 23,7 s pour 657 à 11 308 trades) | log `speed_streaming_job.txt` |
| Chargement des modèles Production | 12,3 s | idem |

Remarque : le log `speed_streaming_job.txt` contient un avertissement « copie JDBC échouée » avec `InterruptedException` à la fin du rejeu : c'est l'arrêt du job (`--run-seconds 150`) pendant un micro-batch en cours, pas une erreur en régime ; cohérent avec le moment de l'arrêt mais non reproduit isolément.

## 7. Surveillance (relevés du 2026-12-06)

| Chiffre | Valeur | Source exacte |
|---|---|---|
| Contrôles par relevé | 26 (17 OK, 2 WARN, 7 CRIT) | log `monitor_pipeline.txt` (« état global ») |
| Délai de détection p95 (alertes en direct, 24 h) | 118 s (p50 56 s, 14 alertes en direct, 11 rejouées exclues) | log `monitor_pipeline.txt` ; avant filtre des rejeux : 2 470 s (relevé d'essai, non conservé) |
| Retard du batch | 80,5 h (watermark 2026-12-03 14:58) | log `monitor_pipeline.txt` |
| PSI maximal | 2,70 (`realized_vol_15m`) ; return_15m 0,65 ; return_5m 0,54 ; return_1m 0,36 ; vwap_deviation 0,30 | log `monitor_pipeline.txt` |
| Volatilité médiane de BTC : train / batch 30 nov-3 déc / speed 24 h | 3,2e-4 / 19,9e-4 / 13,6e-4 | log `psi_diagnostic.txt` |
| Référence de dérive | 79 classes, 8 features, identique après reconstruction | log `monitor_pipeline.txt` (« état Postgres ») |
| Lignes de `serving.latest_windows` après arrêt du job (copie atomique) | 562 (0 avant correction) | log `speed_streaming_job_atomic_refresh.txt` |
| Tests | 30 passent (dont 10 de surveillance) | `scripts/run_tests.sh` |

## 8. Autres chiffres de la chaîne complète

Durées des 17 étapes de `scripts/verify_m2_chain.sh` : `docs/verification_logs/chain_etapes.tsv`.
