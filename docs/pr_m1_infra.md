# PR pour Malak (M1) : correctifs infra découverts en démarrant la stack (macOS / Docker Desktop)

Branche : `feat/m2-analytics-ml` (commits `fix(infra)` / `fix(ingestion)`, séparés du code M2).
Chaque commit est indépendant : tu peux les cherry-picker un par un.

## Résumé

En rejouant la chaîne complète sur un Mac (Docker Desktop, 8 Go RAM / 4 CPU), cinq blocages sont apparus.
Tous sont corrigés ci-dessous et la chaîne `ingestor -> Kafka -> Bronze -> Silver` tourne de bout en bout
(927 360 klines, trades et orderbook live en Silver).

| # | Commit | Fichier(s) | Problème | Correction |
|---|--------|-----------|----------|-----------|
| 1 | `fix(infra): build MinIO from source` | `docker/minio/Dockerfile`, `docker-compose.yml` | `minio/minio:latest` n'est plus publié (Docker Hub / Quay : `pull access denied`), et `dl.min.io` renvoie `410 Gone` : impossible de démarrer MinIO. | Image `cryptosentinel-minio:1.0` compilée depuis les sources officielles (`go install` à des commits fixés, mc inclus). Le `healthcheck` `mc ready local` fonctionne via `MC_HOST_local`. |
| 2 | `fix(infra): drop redundant apt-get curl install` | `docker/spark/Dockerfile` | `apt-get update` échoue (`403 Forbidden` de `ports.ubuntu.com` sur le User-Agent d'apt en HTTP depuis certains réseaux). | Étape supprimée : `curl` est déjà dans l'image `apache/spark:3.5.3-python3`. |
| 3 | `fix(infra): make postgres init script executable` | `docker/postgres/init-multiple-dbs.sh` | `cs-postgres` sort en code 126 (`bad interpreter: Permission denied`) : le script est en mode 644 alors que l'entrypoint l'exécute. Les bases `airflow_db`, `mlflow_db`... ne sont jamais créées. | Mode 755 (`git update-index --chmod=+x`). Contenu inchangé. |
| 4 | `fix(infra): make MLflow host port configurable` | `docker-compose.yml`, `.env.example` | Sur macOS, le port 5000 est pris par AirPlay Receiver (ControlCenter) : `cs-mlflow` ne démarre pas. | `"${MLFLOW_HOST_PORT:-5000}:5000"`. Défaut inchangé (5000). L'URL interne `http://mlflow:5000` est inchangée. Sur Mac : `MLFLOW_HOST_PORT=5001` dans `.env`. |
| 5 | `fix(infra): expose MLflow tracking and MinIO credentials to Spark` | `docker-compose.yml` | Les jobs Spark (M2) ne savent pas joindre MLflow. | Ajout de `MLFLOW_TRACKING_URI`, `MLFLOW_S3_ENDPOINT_URL`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` sur `spark-master` et `spark-worker`. Validé : `mlflow-skinny==2.16.2` suffit pour `mlflow.spark.log_model/load_model` (aucun changement de Dockerfile). |
| 6 | `fix(ingestion): use integer acks=1` | `services/binance_ingestor/ingestor.py` | **Bug bloquant** : `acks="1"` (chaîne) est rejeté silencieusement par `kafka-python-ng`. `send()` retourne, le tampon se remplit, puis `KafkaTimeoutError: Failed to allocate memory`. Les topics restaient à l'offset 0 : aucune donnée live n'arrivait jamais en Bronze. | `acks=1` (entier). Vérifié : offsets qui avancent (~100 trades/s). |

## Comment tester

```bash
cp .env.example .env            # puis, sur Mac : echo "MLFLOW_HOST_PORT=5001" >> .env
docker compose --profile core --profile mlops up -d --build
docker compose ps               # postgres/minio healthy, mlflow Up
docker exec cs-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic binance.trades.raw --time -1
```

## Points d'attention (non corrigés, à ta décision)

* **Topic CDC absent** : `bronze_stream_writer.py` démarre aussi un flux sur `pg_compliance.public.traders_simules`.
  Tant que le connecteur Debezium n'est pas enregistré, ce topic n'existe pas et **toute l'application plante**
  (`UnknownTopicOrPartitionException`), y compris les flux trades/orderbook. Contournement utilisé :
  `kafka-topics.sh --create --if-not-exists --topic pg_compliance.public.traders_simules`.
  Suggestion : créer ce topic dans le compose (service d'init Kafka) ou rendre le flux CDC optionnel.
* **Disque** : Docker a besoin d'environ 20 Go. Un disque saturé corrompt les images en cours d'extraction
  (`input/output error`, `unable to find user appuser`) ; il faut alors `docker rmi` puis re-pull.
* **Python 3.8** dans l'image Spark (Ubuntu 20.04) : à garder en tête pour les dépendances.
* Des messages de test (`{"probe": 1}`...) ont été injectés dans `binance.trades.raw` pendant le diagnostic :
  ils sont rejetés en quarantaine (`invalid_symbol`), ce qui valide aussi ton contrôle qualité.

Co-Authored-By: Claude Sonnet 5.5 <noreply@anthropic.com>
