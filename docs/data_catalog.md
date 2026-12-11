# Catalogue de Données & Lineage — CryptoSentinel (Membre 3)

Ce dictionnaire recense l'ensemble des sources, topics, tables Delta Lake, modèles MLflow et tables PostgreSQL réellement déployés dans CryptoSentinel, avec leur propriétaire, leur fraîcheur, leur rétention et leur **classification RGPD**.

> **Nomenclature de classification RGPD utilisée :**
> - **`PII Sensible`** : contient des données personnelles identifiables en clair (nom, email, IP, adresse wallet) — accès strictement interdit au rôle `compliance_analyst`.
> - **`Pseudonymisé`** : identifiants directs supprimés ou hachés (SHA-256 + sel `RGPD_SALT`), ré-identification impossible sans le sel.
> - **`Public / Marché`** : données de marché cryptomonnaies (prix, volumes, carnet d'ordres, indicateurs ML) — aucune donnée personnelle.
> - **`Audit sans PII`** : preuves d'effacement (Art. 17) ou de purge périodique (Art. 5(1)(e)), conservées sans aucune donnée personnelle.

---

## 1. Sources externes & Base opérationnelle (`compliance_db`)

| Nom / Table | Couche | Description | Colonnes clés | Propriétaire | Fraîcheur | Rétention | Classification RGPD |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `binance_vision.monthly_klines_1m` | Source Batch | Archives mensuelles OHLCV 1 min (7 paires : BTC, ETH, SOL, XRP, DOGE, PEPE, SHIB) | `open_time, open, high, low, close, volume, quote_asset_volume` | M1 | Mensuelle / à la demande | Externe (Binance Vision) | **Public / Marché** |
| `binance_ws.aggTrade` | Source Stream | Flux WebSocket Binance temps réel des trades exécutés | `symbol, trade_id, price, quantity, is_buyer_maker, trade_time_ms` | M1 | Temps réel (~100 msg/s) | Flux non persistant | **Public / Marché** |
| `binance_ws.bookTicker` | Source Stream | Flux WebSocket Binance du meilleur bid/ask (throttlé 1 s) | `symbol, update_id, best_bid_price, best_bid_qty, best_ask_price, best_ask_qty` | M1 | Temps réel (1 s) | Flux non persistant | **Public / Marché** |
| `compliance_db.public.traders_simules` | Source CDC | Comptes traders simulés (Faker) capturés par Debezium (`REPLICA IDENTITY FULL`) | `trader_id, username, full_name, email, ip_address, wallet_address, country, risk_flag` | M1 | Continue (CDC) | Durée de la relation / Art. 17 | **PII Sensible** |
| `compliance_db.public.clients_compliance` | Source CDC | Analystes / clients abonnés aux alertes CryptoSentinel | `client_id, full_name, email, organization, alert_threshold` | M1 | Continue (CDC) | Durée d'abonnement | **PII Sensible** |
| `compliance_db.public.watchlists` | Source CDC | Paires crypto suivies par chaque client conformité | `watchlist_id, client_id, symbol, active` | M1 | Continue (CDC) | Durée d'abonnement | **Interne / Technique** |

---

## 2. Bus d'ingestion Apache Kafka (`kafka:9092`)

| Topic Kafka | Description | Format clé / valeur | Propriétaire | Fraîcheur | Rétention | Classification RGPD |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `binance.trades.raw` | Flux brut des trades WebSocket + simulateur Pump & Dump | Clé `symbol`, JSON | M1 | Temps réel | 24 heures (`KAFKA_LOG_RETENTION_HOURS`) | **Public / Marché** |
| `binance.orderbook.raw` | Flux brut du carnet d'ordres | Clé `symbol`, JSON | M1 | Temps réel | 24 heures | **Public / Marché** |
| `pg_compliance.public.traders_simules` | Événements CDC Debezium (`before` / `after` / `op`) | Enveloppe JSON Debezium | M1 | Temps réel | 24 heures | **PII Sensible** |
| `pg_compliance.public.clients_compliance` | Événements CDC Debezium des clients conformité | Enveloppe JSON Debezium | M1 | Temps réel | 24 heures | **PII Sensible** |
| `pg_compliance.public.watchlists` | Événements CDC Debezium des watchlists | Enveloppe JSON Debezium | M1 | Temps réel | 24 heures | **Interne / Technique** |

---

## 3. Lakehouse MinIO — Couche Bronze (`s3a://lakehouse/bronze/...`)

| Table Delta | Description | Colonnes clés | Propriétaire | Fraîcheur | Rétention | Classification RGPD |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `bronze/historical_klines` | Bougies 1 min brutes (Stockées en String sans perte, partitionnées par `symbol`) | `symbol, open_time..taker_buy_quote_vol, source_file, ingestion_timestamp` | M1 | Quotidienne (DAG) | 365 jours (historique ML) | **Public / Marché** |
| `bronze/trades` | Archive brute des trades Kafka avec métadonnées d'offset | `kafka_key, raw_value, kafka_topic, kafka_offset, ingestion_timestamp` | M1 | Continue / Batch | **90 jours** (purge auto `gdpr_retention_dag`) | **Public / Marché** |
| `bronze/orderbook` | Archive brute du carnet d'ordres Kafka | `kafka_key, raw_value, kafka_topic, kafka_offset, ingestion_timestamp` | M1 | Continue / Batch | **90 jours** (purge auto `gdpr_retention_dag`) | **Public / Marché** |
| `bronze/cdc_traders` | Événements Debezium bruts des traders (contient PII dans `raw_value`) | `kafka_key, raw_value, kafka_offset, ingestion_timestamp` | M1 | Continue / Batch | **90 jours** + purge immédiate Art. 17 (`DELETE` + `VACUUM(0)`) | **PII Sensible** |

---

## 4. Lakehouse MinIO — Couche Silver & Quarantaine (`s3a://lakehouse/silver/...`, `quarantine/...`)

| Table Delta | Description | Colonnes clés | Propriétaire | Fraîcheur | Rétention | Classification RGPD |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `silver/historical_klines_1m` | Bougies 1 min typées, filtrées (`open/close > 0`, `high >= low`) et dédupliquées | `symbol, window_start, window_end, open, high, low, close, volume, number_of_trades` | M1 | Quotidienne (DAG) | 365 jours | **Public / Marché** |
| `silver/trades` | Trades valides typés et dédupliqués sur `(symbol, trade_id)` | `symbol, trade_id, price, quantity, quote_volume, is_buyer_maker, trade_time` | M1 | Quotidienne / Micro-batch | 180 jours | **Public / Marché** |
| `silver/orderbook` | Carnet d'ordres enrichi (`mid_price`, `spread_bps`, `orderbook_imbalance`) | `symbol, update_id, best_bid_price, best_ask_price, mid_price, spread_bps, orderbook_imbalance, event_time` | M1 | Quotidienne / Micro-batch | 180 jours | **Public / Marché** |
| `silver/users_anon` | Dernier état connu par trader, pseudonymisé SHA-256 + sel (`full_name` supprimé) | `trader_id, username, email_hash, ip_hash, wallet_hash, country, risk_flag, updated_at` | M1 | Quotidienne / CDC | Durée légale + purge Art. 17 | **Pseudonymisé** |
| `quarantine/trades_rejected` | Trades rejetés lors de la porte qualité (`invalid_symbol`, `price_non_positive`, etc.) | `symbol, trade_id, price, quantity, rejection_reason, quarantined_at` | M1 | Quotidienne (DAG) | 30 jours | **Public / Marché** |
| `quarantine/orderbook_rejected` | Snapshots carnet rejetés (`spread_negatif_ask_lt_bid`, etc.) | `symbol, update_id, best_bid_price, best_ask_price, rejection_reason, quarantined_at` | M1 | Quotidienne (DAG) | 30 jours | **Public / Marché** |

---

## 5. Lakehouse MinIO — Couche Gold Lambda, ML & Étoile (`s3a://lakehouse/gold/...`)

| Table Delta / Modèle | Description | Colonnes / Métriques clés | Propriétaire | Fraîcheur | Rétention | Classification RGPD |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `gold/gold_market_windows` | Batch Layer : bougies 1 min + 11 features partagées (`features_engine.py`) | `symbol, window_start, close, volume_zscore_30m, buy_pressure_ratio, realized_vol_15m, market_session, category, layer_source='batch'` | M2 | Quotidienne (DAG) | 365 jours | **Public / Marché** |
| `gold/_batch_watermark` | Watermark temporel de chaque run Batch (clé de réconciliation Lambda) | `run_id, computed_at, watermark_ts, rows_total, rows_klines, rows_live` | M2 | Quotidienne (DAG) | 365 jours | **Interne / Technique** |
| `gold/gold_speed_windows` | Speed Layer : fenêtres 1 min scorées en continu par les modèles Production | Colonnes Batch + `avg_spread_bps, avg_orderbook_imbalance, pump_score, predicted_vol_5m, layer_source='speed'` | M2 | Continue (~10 s) | 30 jours | **Public / Marché** |
| `gold/gold_speed_orderbook_1m` | Agrégat 1 min du carnet d'ordres temps réel | `symbol, window_start, avg_spread_bps, avg_orderbook_imbalance, orderbook_snapshots` | M2 | Continue (~10 s) | 30 jours | **Public / Marché** |
| `gold/gold_realtime_alerts` | Alertes Pump & Dump générées par le Speed Layer (`Vert`/`Orange`/`Rouge`) | `alert_id, symbol, window_start, pump_score, predicted_vol_5m, risk_level, reason, created_at` | M2 | Continue (~10 s, latence alerte 31–63 s) | 365 jours (conformité) | **Public / Marché** |
| `gold/gold_market_unified` | Vue Lambda matérialisée (Batch `< watermark` UNION Speed `>= watermark`, 0 doublon) | `symbol, window_start, pump_score, predicted_vol_5m, avg_spread_bps, avg_orderbook_imbalance, layer_source` | M2 | Quotidienne (DAG) | 365 jours | **Public / Marché** |
| `gold/ml_training_set` | Jeu d'entraînement/test ML étiqueté sans fuite temporelle | `symbol, window_start, split, is_synthetic, 11 features, label_pump_dump, target_future_vol_5m` | M2 | Hebdomadaire / Manuel | 365 jours | **Public / Marché** |
| `mlflow://cryptosentinel_pump_dump` | Modèle MLflow Registry détection Pump & Dump (RandomForest, stage `Production`, alias `champion`) | Métrique promotion : `pr_auc` | M2 | Hebdomadaire / Manuel | Historique versions MLflow | **Public / Marché** |
| `mlflow://cryptosentinel_volatility` | Modèle MLflow Registry régression volatilité 5 min (RandomForest, `Production` / `champion`) | Métrique promotion : `rmse` | M2 | Hebdomadaire / Manuel | Historique versions MLflow | **Public / Marché** |
| `gold/gold_dim_asset` | Dimension Actifs du schéma en étoile | `asset_key, symbol, base_asset, category, tier` | M2 | Quotidienne (DAG) | Permanente | **Public / Marché** |
| `gold/gold_dim_time` | Dimension Temps (grain heure UTC + sessions Asie / Europe / US) | `time_key, full_date, hour, day_of_week, day_name, market_session` | M2 | Quotidienne (DAG) | Permanente | **Public / Marché** |
| `gold/gold_dim_risk_level` | Dimension Niveau de risque (1 Normal, 2 Volatilité élevée, 3 Suspicion Pump & Dump) | `risk_key, risk_label` | M2 | Quotidienne (DAG) | Permanente | **Public / Marché** |
| `gold/gold_fact_market_windows` | Table de faits analytique Gold scorée | `asset_key, time_key, risk_key, window_start, volume_usdt, vwap, realized_vol, predicted_vol, pump_score, is_alert, scored_out_of_sample` | M2 | Quotidienne (DAG) | 365 jours | **Public / Marché** |

---

## 6. PostgreSQL Serving & BI (`analytics_db`)

| Table / Vue | Schéma | Consommateur | Description | Propriétaire | Fraîcheur | Classification RGPD |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `analytics.gold_dim_*`, `analytics.gold_fact_market_windows` | `analytics` | Apache Superset | Copie JDBC de l'étoile Gold (rafraîchie par `sync_gold_to_postgres.py`) | M2 | Quotidienne (DAG) | **Public / Marché** |
| `analytics.v_market_windows_enriched` | `analytics` | Apache Superset | Vue BI dénormalisée (étoile + volatilités en bps) pour filtres globaux | M3 | Temps réel (vue SQL) | **Public / Marché** |
| `serving.latest_windows` | `serving` | Grafana Live Radar | Fenêtres des 120 dernières minutes (remplacement atomique via `_stg`) | M2 | Continue (~10 s) | **Public / Marché** |
| `serving.realtime_alerts` | `serving` | Grafana & Superset | Alertes Pump & Dump des 24 dernières heures | M2 | Continue (~10 s) | **Public / Marché** |
| `serving.v_realtime_alerts_export` | `serving` | Apache Superset | Vue exportable CSV du journal des incidents enrichie avec `category` | M3 | Temps réel (vue SQL) | **Public / Marché** |
| `serving.gx_quality_metrics` / `gx_quality_latest` | `serving` | Apache Superset | Taux de réussite Great Expectations (%) par suite et global (`__ALL__`) | M3 | Après chaque run GX | **Interne / Technique** |
| `serving.monitoring_metrics` / `monitoring_latest` | `serving` | Grafana Platform Health | 26 contrôles de surveillance M2 (fraîcheur, délai p95, PSI drift, âge modèles) | M2 | Périodique (purge 30 j) | **Interne / Technique** |
| `serving.pipeline_alerts` | `serving` | Airflow / Exploitation | Journal d'alertes d'échec et d'audit des exécutions DAG Airflow | M3 | Temps réel (callbacks) | **Interne / Technique** |

---

## 7. Tables d'Audit RGPD (`s3a://lakehouse/gold/...`)

| Table Delta | Description | Colonnes clés | Propriétaire | Rétention | Classification RGPD |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `gold/gdpr_audit_log` | Preuves d'effacement Droit à l'oubli (RGPD Art. 17) produites par `gdpr_right_to_be_forgotten.py` | `request_id, erased_trader_id, tables_purged, bronze_rows_deleted, silver_rows_deleted, vacuum_executed, legal_basis, executed_at_utc` | M1 | 5 ans (obligation légale) | **Audit sans PII** |
| `gold/gdpr_retention_log` | Preuves de purge périodique Bronze (RGPD Art. 5(1)(e)) produites par `retention_cleanup.py` | `run_id, table_path, retention_days, rows_expired, rows_deleted, vacuum_executed, dry_run, status, legal_basis, executed_at_utc` | M3 | 5 ans (obligation légale) | **Audit sans PII** |

---

## 8. Architecture OpenLineage & Marquez (`http://localhost:3001`)

1. **Airflow -> Marquez (natif, actif)** : configuré dans `docker-compose.override.yml` via `AIRFLOW__OPENLINEAGE__TRANSPORT` pointant sur `http://marquez-api:5001/api/v1/lineage` (namespace `cryptosentinel`). Chaque exécution de tâche Airflow émet automatiquement ses événements `START` / `COMPLETE` / `FAIL`.
2. **Catalogue complet Sources -> Bronze -> Silver -> Gold -> ML -> Serving** : émis par `src/governance/openlineage_emitter.py` (appelé automatiquement en dernière étape de `cryptosentinel_pipeline`), avec facettes `schema`, `documentation`, `dataSource` et tags RGPD (`PII`, `PSEUDONYMIZED`, `PUBLIC_MARKET`, `SENSITIVE`, `AUDIT_RGPD`).
3. **Intégration native Spark OpenLineage (en coordination avec M1/M2)** : pour activer en complément l'écoute fine au niveau de chaque `spark-submit` (sans modifier le code Python de M1/M2), il suffit d'ajouter le JAR `io.openlineage:openlineage-spark_2.12:1.23.0` dans `docker/spark/Dockerfile` et de passer à `spark-submit` :
   ```bash
   --conf spark.extraListeners=io.openlineage.spark.agent.OpenLineageSparkListener \
   --conf spark.openlineage.transport.type=http \
   --conf spark.openlineage.transport.url=http://marquez-api:5001 \
   --conf spark.openlineage.namespace=cryptosentinel
   ```
