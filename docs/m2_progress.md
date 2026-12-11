# Suivi M2 : Analytics, Lambda & Machine Learning

Branche `feat/m2-analytics-ml`. Environnement : macOS, Docker Desktop (8 Go RAM / 4 CPU / 50 Go disque).
Date de démarrage : 03/12/2026. Rendu : 13/12/2026.

Les sections « Reformulation / Quiz / Entraînement oral » de chaque étape sont regroupées à la fin du fichier.

---

## Étape 0 : Démarrage de la stack (infra)

**Fait**
* Branche `feat/m2-analytics-ml` créée depuis `origin/malakzaoufy`, upstream retiré pour ne jamais pousser sur la branche de M1.
* Stack `core` + `mlops` démarrée ; 6 commits séparés `fix(infra)` / `fix(ingestion)` (détail dans `docs/pr_m1_infra.md`).
* `mlflow-skinny==2.16.2` suffit : test réel `mlflow.spark.log_model` puis `load_model` depuis un conteneur Spark, artefacts sur MinIO.

**Problèmes rencontrés (et ordre de découverte)**
1. `minio/minio:latest` introuvable (images + binaires retirés par MinIO) -> compilation depuis les sources.
2. Disque Mac plein (156 Mo libres) pendant le build -> `input/output error`, images corrompues, démon Docker figé. Redémarrage de Docker Desktop, libération d'espace, re-pull des images corrompues (`apache/kafka`, `postgres`).
3. `apt-get update` en 403 dans le build Spark -> étape supprimée (curl déjà présent).
4. `cs-postgres` code 126 -> script d'init en mode 644.
5. Port 5000 pris par AirPlay (macOS) -> port hôte MLflow configurable (5001).
6. Ingestor : `acks="1"` (chaîne) -> aucune donnée n'arrivait dans Kafka. **Bug de fond** diagnostiqué en rejouant le producteur à l'identique avec un callback d'erreur.
7. `bronze_stream_writer.py` plante sans le topic CDC Debezium -> topic vide créé à la main.

**Choix et alternatives**
| Choix | Alternatives | Pourquoi |
|---|---|---|
| MinIO compilé depuis les sources à des commits fixés | `bitnamilegacy/minio` (archivé, plus de correctifs), SeaweedFS/Garage (change la stack imposée) | Même logiciel, reproductible, aucune image tierce |
| Retirer le `apt-get curl` | Passer apt en HTTPS | curl existe déjà ; moins de dépendances réseau au build |
| Arrêter `kafka-ui`, `kafka-connect`, `airflow` pendant mon travail | Tout laisser | Économie d'environ 1,8 Go de RAM ; ils servent M1/M3 |

**RAM observée (stack complète, au repos)** : ~3,7 Go de conteneurs (airflow 1,1 Go, mlflow 0,65 Go, kafka 0,47 Go, kafka-connect 0,44 Go, spark-worker 0,22 Go, spark-master 0,24 Go, minio 0,08 Go, postgres 0,09 Go).

---

## Étape 1 : Environnement et Silver en local

**Fait** : chaîne de M1 rejouée dans l'ordre.

| Job | Durée | Résultat |
|---|---|---|
| `download_binance_vision.py` (3 mois, `BINANCE_MONTH`=2026-08, 2026-09, 2026-10) | ~1 min | 21 CSV, 927 360 lignes, 92 Mo |
| `bronze_stream_writer.py` (availableNow) | ~40 s | trades + orderbook archivés |
| `bronze_batch_loader.py` | 15 s | Bronze `historical_klines` |
| `bronze_to_silver.py` | 22 s | voir ci-dessous |
| `verify_silver.py` | 16 s | OK |

**Silver obtenu**
* `historical_klines_1m` : 927 360 lignes = 7 symboles x 132 480 minutes (aucun trou), du 2026-08-01 au 2026-10-31 23:59.
* `trades` : 15 684 lignes valides (2 rejets = mes messages de test), live du 2026-12-03.
* `orderbook` : 832 lignes valides.

**Constats importants pour la suite**
* **Trou temporel** : klines jusqu'au 31/10, live à partir du 03/12. Novembre n'est pas publié en mensuel (404). Option d'amélioration : télécharger les fichiers *daily* de Binance Vision pour novembre (non fait, hors périmètre).
* **Liquidité très inégale en live** : SHIBUSDT 13 trades en 2 min, PEPEUSDT 89, BTCUSDT 10 096. Les bougies live des altcoins ont des minutes vides, alors que Binance remplit ces minutes (open=high=low=close=clôture précédente, volume 0). Conséquence de design (étape 2) : densification des bougies et fenêtres basées sur le temps, pas sur le numéro de ligne.
* Python 3.8 dans l'image Spark.

---

## Étape 2 : `src/common/features_engine.py` (module partagé)

**Fait** : `trades_to_bars_1m` (schéma identique aux klines, `min_by/max_by`), `orderbook_to_1m`, `densify_bars_1m`, `compute_features`, constantes (`FEATURE_COLUMNS`, `SYMBOL_CATEGORY`, `MARKET_SESSIONS`). 10 tests pytest dans `cs-spark-master` (`bash scripts/run_tests.sh`), 10 s.
Sessions UTC : Asie [0h-8h[, Europe [8h-14h[, US [14h-22h[, Off-hours [22h-24h[.

**Choix et alternatives**
| Choix | Alternative | Pourquoi |
|---|---|---|
| Fenêtres temporelles (`rangeBetween` en secondes) | `lag`/`rowsBetween` par lignes | une minute manquante (ou le trou de novembre) décalerait silencieusement les retards ; ici -> NULL |
| `densify_bars_1m` (trous <= 30 min) | ignorer les minutes vides | Binance remplit ces minutes ; indispensable pour que bougies live = klines (test d'équivalence) |
| z-score borné à +/-10, `vwap_deviation` relatif | z-score brut, prix brut | évite les infinis après un silence ; comparable BTC/PEPE |
| pytest installé dans `data/_pylib` | modifier l'image Docker | fichier de M1 intact |

**Problèmes** : deux tests faux de ma part (série de test irréaliste), corrigés ; aucun bug du moteur. Python 3.8 dans l'image.

## Étape 3 : Batch Layer `src/lambda/batch_gold_job.py`

Klines U bougies des trades live (minutes complètes), klines prioritaires (`left_anti join`), `compute_features`, `MERGE INTO gold/gold_market_windows` sur `(symbol, window_start)`, watermark ajouté dans `gold/_batch_watermark`.
Résultat : 927 374 lignes, **0 doublon**, 2e run identique (`numTargetRowsInserted=0`, `MatchedUpdated=927 374`). Durée 31-44 s ; RAM spark-master/worker ~1 Go en pic.
Limite connue : le MERGE réécrit toutes les lignes (pas de condition de changement) ; acceptable à cette taille.

## Étape 4 : Machine Learning

* **Calibration des labels (données réelles)** : seuils « manuel » (+3 %, z>3, repli -2 %) = **4 épisodes** sur 927 k fenêtres. Seuils retenus : +1,5 %, z>3, repli < -1 % sous 15 min = 39 épisodes (27 memecoins).
* **Jeu d'entraînement** : coupure chronologique le 2026-10-13 (80/20 par date) + embargo de 15 min. Réel : 30 positifs train / 9 test. Synthétique : 160 épisodes (120 train / 40 test, 30 % sans dump = « hard negatives »), 150 + 56 positifs : **84 % des positifs sont synthétiques** (limite à assumer).
* **Pump & Dump** (CV 3 folds chronologiques, PR-AUC) : GBT cv 0,725 ; RF cv 0,683. Test PR-AUC tout / réel / synthétique : GBT 0,493 / 0,290 / 0,657 ; **RF 0,568 / 0,271 / 0,605**. Sur le test réel (seuil 0,5) : RF précision 0,13, rappel 0,89 (8 sur 9), F1 0,23. Règle de base (z>3 & achat>0,7) : précision 0 % sur 2 362 alertes.
* **Volatilité 5 min** (réel, test) : RMSE naïf 0,000637 ; linéaire 0,000606 ; GBT 0,000602 ; **RF 0,000600** (R² 0,523). Gain modeste mais net vs persistance.
* **Registry** : `cryptosentinel_pump_dump` v1 et `cryptosentinel_volatility` v1 (RF) en Production (alias `champion`). Relance idempotente.
* Temps : prepare 27 s ; train P&D 10,5 min ; volatilité 15 min ; RAM pic ~1 Go (master) et ~0,95 Go (worker).

**Limites honnêtes** : 9 positifs réels dans le test -> métriques « réel » très bruitées ; pas d'historique de carnet d'ordres -> features issues des bougies seulement ; la précision (13 %) reste faible : le modèle est un filtre de priorisation, pas un oracle.

**Problèmes** : matplotlib absent -> installé hors image (`scripts/setup_ml_deps.sh`) ; la sortie de `docker exec` perdue lors d'une interruption -> jobs longs lancés en arrière-plan avec log fichier.

---



## Étape 4 bis : correctif d'enregistrement des modèles (découvert à l'étape 5)
**Problème** : en chargeant les modèles Production dans le speed, erreur `RDD is empty`. Cause : `mlflow.spark.log_model` écrit les données du modèle dans le /tmp du **worker** (autre conteneur) ; MLflow ne stockait que des fichiers `_SUCCESS`.
**Correction** : `dfs_tmpdir="s3a://lakehouse/tmp/mlflow_log"` + `spark.hadoop.fs.defaultFS=s3a://lakehouse` (sans lui : `Wrong FS: s3a://..., expected file:///`), chargeur `src/ml/registry_loader.py`, garde-fou dans `promote_models.py`. Réentraînement : métriques identiques (graine fixée). Temps perdu : ~1 h 20 de réentraînement avorté (le premier échec a coûté 79 min avant de lire le log : leçon, tester le logging sur un mini-modèle d'abord, ce que j'ai fait ensuite).

## Étape 5 : Speed Layer
**Fait** : `speed_streaming_job.py` (Kafka → micro-batch 10 s → buffer de trades → réagrégation des minutes touchées → `compute_features` partagé → scoring des modèles Production chargés une fois → `gold_speed_bars/windows`, `gold_realtime_alerts`, copie JDBC `serving.*`). Chronomètre par phase dans le log.
**Choix** : `foreachBatch` (fonctions de fenêtre non supportées en streaming structuré) ; buffer + recalcul des minutes touchées (idempotent, tolère le retard) ; ID d'alerte déterministe (sha2) pour éviter les doublons ; règle d'appoint (z>3, achats>0,7, return_5m>3 %) en plus du modèle pour le niveau Rouge. Alternative écartée : agrégation par fenêtre native (pas de features glissantes).
**Problèmes** : modèles vides (voir ci-dessus) ; table d'alertes absente au premier micro-batch (copie JDBC gardée) ; le simulateur de M1 ne déclenche rien (prix de base périmé et pump+dump dans la même minute) → `scripts/demo_pump_dump.py` (prix de marché réel, pump soutenu 50 s).
**Mesures** : micro-batch 8-12 s (append 0,2 ; agrégation 0,2 ; MERGE barres 1,6 ; features+score 3 ; MERGE fenêtres 2-3 ; JDBC 1 s). Alerte `Rouge` PEPEUSDT (score 0,71) **33 s** après l'injection (autres essais : 31 s et 46 s, voir `docs/m2_verification.md`). RAM : worker ~0,3 Go au repos, exécuteur 1 Go.

## Étape 6 : Réconciliation
**Fait** : `reconcile_gold_view.py` (batch `< watermark` ∪ speed `>= watermark`, dédoublonnage priorité batch, table Delta `gold_market_unified`), `scripts/verify_lambda_reconciliation.py`.
**Résultat** : 0 doublon ; jonction de 1 minute sur les 7 symboles ; écart relatif batch/speed max **1,6e-14** sur les fenêtres communes (hors 36 min de warm-up).
**Choix** : watermark du dernier run batch (pas T-1h fixe) ; table matérialisée (pas de metastore Hive). **Problème** : le premier test affichait 4,9e-3 sur `volume` : simple ordre d'addition flottante sur des valeurs ~1e10, corrigé par une tolérance relative (et non en élargissant la tolérance absolue).
**Temps** : 27 s (réconciliation), ~30 s (vérification).

## Étape 7 : Cube analytique
**Fait** : `build_gold_cube.py` (3 dimensions + 928 637 faits, 35 s), `sql/analytics_cube_queries.sql` (6 requêtes : 2 CUBE, 2 ROLLUP, 1 GROUPING SETS, 1 fenêtrage), `run_olap_queries.py`, `sync_gold_to_postgres.py` (22 s, 4 tables + index).
**Choix** : JDBC Postgres plutôt que Spark Thrift Server (RAM, simplicité Superset). Colonne `scored_out_of_sample` pour ne pas citer de performance dans l'échantillon. Cohérence vérifiée : alertes par catégorie 3 108 + 2 941 + 5 600 = total 11 649.
**Problèmes** : Spark ne résout pas `GROUPING(a.col)` dans `ORDER BY`/`HAVING` avec colonnes qualifiées ou expressions → indicateurs déplacés dans le `SELECT` et sous-requêtes. Premier lancement avec `$SUB` dans zsh (pas de découpage de variable).

---
# Récapitulatif d'entraînement à l'oral (par étape)

## Étape 1 : environnement et Silver
- **Reformulation** : on a monté la stack Docker sur Mac, recompilé MinIO (images retirées), réparé six points de l'infra de M1, et rejoué Bronze → Silver pour avoir les données.
- **Quiz** : (1) Pourquoi compiler MinIO ? (2) Pourquoi `acks=1` entier ? (3) Que fait-on si le disque passe sous 5 Go ?
- **Phrase** : « J'ai d'abord fiabilisé la plateforme de M1 sans toucher à son code métier, via des commits séparés et un message de PR. »

## Étape 2 : moteur de features partagé
- **Reformulation** : une seule fonction `compute_features` calcule 11 features sur des fenêtres temporelles, utilisée par le batch et le speed.
- **Quiz** : (1) Pourquoi des fenêtres en secondes plutôt que `lag` ? (2) À quoi sert `densify_bars_1m` ? (3) Pourquoi borner le z-score ?
- **Phrase** : « Le risque classique de Lambda, c'est deux codes qui divergent ; je l'élimine en n'écrivant le calcul qu'une fois, et je le prouve par un écart de 1e-14. »

## Étape 3 : Batch Layer
- **Reformulation** : le batch recalcule les fenêtres sur klines + trades live et fusionne par MERGE ; un watermark note jusqu'où le batch est fiable.
- **Quiz** : (1) Pourquoi MERGE et pas append ? (2) Que contient `_batch_watermark` ? (3) Que se passe-t-il si on relance le job deux fois ?
- **Phrase** : « Le batch est idempotent : le relancer ne crée aucun doublon. »

## Étape 4 : ML
- **Reformulation** : deux modèles MLflow (anti-pump classifieur, volatilité régression), évalués en chronologique, promus seulement s'ils battent le champion.
- **Quiz** : (1) Pourquoi la PR-AUC et pas l'accuracy ? (2) Pourquoi un embargo de 15 min ? (3) Pourquoi `dfs_tmpdir` en cluster ?
- **Phrase** : « Le futur n'est utilisé que pour fabriquer l'étiquette, jamais comme variable, et le test est strictement postérieur à l'entraînement. »

## Étape 5 : Speed Layer
- **Reformulation** : Kafka → micro-batch toutes les 10 s → mêmes features → score des modèles → alerte Vert/Orange/Rouge en base en 31 à 63 s (4 mesures : 33, 31, 46).
- **Quiz** : (1) Pourquoi `foreachBatch` ? (2) Pourquoi recalculer les minutes touchées ? (3) Pourquoi le simulateur de M1 ne déclenchait-il rien ?
- **Phrase** : « Le temps réel est borné par le trigger de 10 s et le micro-batch de ~10 s ; 31 à 63 s mesurés (trois essais) pour une cible de 30 s. »

## Étape 6 : Réconciliation
- **Reformulation** : la vue unifiée prend le batch avant le watermark et le speed après, sans doublon, avec priorité au batch.
- **Quiz** : (1) Pourquoi priorité au batch ? (2) Pourquoi le watermark plutôt que T-1h ? (3) Pourquoi une tolérance relative ?
- **Phrase** : « Je ne dis pas que les deux couches s'accordent, je le mesure : 0 doublon, jonction d'une minute, écart 1,6e-14. »

## Étape 7 : Cube analytique
- **Reformulation** : schéma en étoile (3 dimensions, 1 fait) interrogé en CUBE/ROLLUP/GROUPING SETS puis copié dans Postgres pour Superset.
- **Quiz** : (1) CUBE vs ROLLUP ? (2) Pourquoi JDBC plutôt que Thrift Server ? (3) Que signifie `scored_out_of_sample` ?
- **Phrase** : « Je ne cite comme performance que les fenêtres postérieures à la coupure d'entraînement. »
