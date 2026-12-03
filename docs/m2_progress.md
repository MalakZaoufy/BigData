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

<!-- Les étapes suivantes sont ajoutées au fil de l'eau. -->
