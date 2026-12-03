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

<!-- Les étapes suivantes sont ajoutées au fil de l'eau. -->
