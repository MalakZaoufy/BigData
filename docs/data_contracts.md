# Contrats de Données — CryptoSentinel (Passation Membre 1 -> M2 & M3)

## 1. Paires suivies (7 actifs)
`BTCUSDT`, `ETHUSDT`, `SOLUSDT`, `XRPUSDT`, `DOGEUSDT`, `PEPEUSDT`, `SHIBUSDT`

## 2. Topics Kafka (interne `kafka:9092` | externe Windows `localhost:29092`)
| Topic | Source | Format clé / valeur |
| :--- | :--- | :--- |
| `binance.trades.raw` | WebSocket Binance (`@aggTrade`) + Simulateur | Clé `symbol`, JSON (`symbol`, `trade_id`, `price`, `quantity`, `is_buyer_maker`, `trade_time_ms`, `source_system`) |
| `binance.orderbook.raw` | WebSocket Binance (`@bookTicker`) + Simulateur | Clé `symbol`, JSON (`symbol`, `update_id`, `best_bid_price`, `best_bid_qty`, `best_ask_price`, `best_ask_qty`) |
| `pg_compliance.public.traders_simules` | Debezium CDC (`compliance_db`) | Enveloppe Debezium (`payload.before`, `payload.after`, `payload.op`) |
| `pg_compliance.public.clients_compliance` | Debezium CDC (`compliance_db`) | Enveloppe Debezium |
| `pg_compliance.public.watchlists` | Debezium CDC (`compliance_db`) | Enveloppe Debezium |

## 3. Tables Delta Lake prêtes dans MinIO (`s3a://lakehouse/...`)

### Couche Bronze (brute)
- `s3a://lakehouse/bronze/historical_klines` (~312 480 lignes brutes Binance Vision)
- `s3a://lakehouse/bronze/trades` (flux Kafka archivé)
- `s3a://lakehouse/bronze/orderbook` (flux Kafka archivé)
- `s3a://lakehouse/bronze/cdc_traders` (événements Debezium bruts)

### Couche Silver (validée Great Expectations, typée, dédupliquée -> **entrée de Membre 2**)
- **`s3a://lakehouse/silver/historical_klines_1m`** : `symbol`, `window_start` (Timestamp), `window_end`, `open`, `high`, `low`, `close`, `volume`, `quote_asset_volume`, `number_of_trades`, `taker_buy_base_vol`, `taker_buy_quote_vol`
- **`s3a://lakehouse/silver/trades`** : `symbol`, `trade_id`, `price`, `quantity`, `quote_volume`, `is_buyer_maker`, `trade_time` (Timestamp), `source_system`
- **`s3a://lakehouse/silver/orderbook`** : `symbol`, `update_id`, `best_bid_price`, `best_bid_qty`, `best_ask_price`, `best_ask_qty`, `mid_price`, `spread_bps`, `orderbook_imbalance`, `event_time`
- **`s3a://lakehouse/silver/users_anon`** : `trader_id`, `username`, `email_hash`, `ip_hash`, `wallet_hash`, `country`, `risk_flag`, `updated_at` *(pseudonymisé RGPD, zéro PII en clair)*

### Quarantaine & Audit RGPD
- `s3a://lakehouse/quarantine/trades_rejected` (avec `rejection_reason`)
- `s3a://lakehouse/quarantine/orderbook_rejected` (avec `rejection_reason`)
- `s3a://lakehouse/gold/gdpr_audit_log` (preuves d'effacement RGPD Art. 17 sans PII)

## 4. Scripts prêts à être orchestrés dans le DAG Airflow (Membre 3)
1. `python3 /opt/spark-apps/src/ingestion/download_binance_vision.py`
2. `spark-submit --master spark://spark-master:7077 /opt/spark-apps/src/lakehouse/bronze_batch_loader.py`
3. `spark-submit --master spark://spark-master:7077 /opt/spark-apps/src/lakehouse/bronze_stream_writer.py`
4. `spark-submit --master spark://spark-master:7077 /opt/spark-apps/src/quality/validate_silver_entry.py`
5. `spark-submit --master spark://spark-master:7077 /opt/spark-apps/src/lakehouse/bronze_to_silver.py`
6. `spark-submit --master spark://spark-master:7077 /opt/spark-apps/src/lakehouse/silver_users_anon.py`
## 5. Couche Gold (Membre 2) : `s3a://lakehouse/gold/...`

Toutes les tables sont Delta. Fenêtre = 1 minute UTC, clé fonctionnelle `(symbol, window_start)`. Les 11 features du modèle sont celles de `src/common/features_engine.py` (une seule implémentation pour batch et speed).

### 5.1 Batch Layer
| Table | Écriture | Colonnes |
|---|---|---|
| `gold_market_windows` | MERGE idempotent (`batch_gold_job.py`) | symbol:string, window_start:timestamp, window_end:timestamp, open, high, low, close, volume, quote_asset_volume:double, number_of_trades:bigint, taker_buy_base_vol:double, taker_buy_quote_vol:double, bar_source:string (`binance_klines`\|`live_trades`), return_1m, return_5m, return_15m, volume_zscore_30m, trade_count_ratio, buy_pressure_ratio, vwap, vwap_deviation, realized_vol_15m:double, hour_utc:int, market_session:string, session_code:int, category:string, category_code:int, layer_source:string (=`batch`), computed_at:timestamp |
| `_batch_watermark` | append, 1 ligne par run | run_id:string, computed_at:timestamp, watermark_ts:timestamp, rows_total:int, rows_klines:bigint, rows_live:bigint |

### 5.2 Speed Layer
| Table | Colonnes |
|---|---|
| `gold_speed_bars` | symbol, window_start, window_end, open, high, low, close, volume, quote_asset_volume, number_of_trades, taker_buy_base_vol, taker_buy_quote_vol, computed_at |
| `gold_speed_windows` | colonnes de `gold_market_windows` (sans `bar_source`) + avg_spread_bps:double, avg_orderbook_imbalance:double, **pump_score:double** (0-1), **predicted_vol_5m:double**, layer_source (=`speed`) ; `hour_utc`, `session_code`, `category_code` y sont en double |
| `gold_speed_orderbook_1m` | symbol, window_start, avg_spread_bps, avg_orderbook_imbalance, orderbook_snapshots (agrégat carnet d'ordres par minute, joint à `gold_speed_bars` pour produire `gold_speed_windows`) |
| `gold_realtime_alerts` | alert_id:string (sha2(symbol\|window_start), 16 car.), symbol, window_start:timestamp, pump_score:double, predicted_vol_5m:double, risk_level:string (`Vert`\|`Orange`\|`Rouge`), reason:string, created_at:timestamp, updated_at:timestamp |
| `speed_trades_buffer`, `_checkpoints/` | internes : ne pas lire |

### 5.3 Vue unifiée et ML
| Table | Contenu |
|---|---|
| `gold_market_unified` | batch (`window_start < watermark`) UNION speed (`>= watermark`), dédoublonné sur `(symbol, window_start)` priorité batch ; ajoute `pump_score`, `predicted_vol_5m`, `avg_spread_bps`, `avg_orderbook_imbalance` (NULL côté batch) et `layer_source`. Reconstruite par `reconcile_gold_view.py` |
| `ml_training_set` | symbol, window_start, split (`train`\|`test`), is_synthetic, episode_id, category, market_session, close, 11 features, label_pump_dump:int, target_future_vol_5m:double |

### 5.4 Étoile analytique (Superset)
| Table | Colonnes |
|---|---|
| `gold_dim_asset` | asset_key:int, symbol, base_asset, category, tier |
| `gold_dim_time` (grain heure) | time_key:int (yyyyMMddHH), full_date:date, hour:int, day_of_week:int, day_name, market_session |
| `gold_dim_risk_level` | risk_key:int (1 Normal, 2 Volatilité élevée, 3 Suspicion Pump & Dump), risk_label |
| `gold_fact_market_windows` | asset_key, time_key, risk_key, window_start, volume_usdt, vwap, close, return_5m, realized_vol, predicted_vol, pump_score, volume_zscore_30m, buy_pressure_ratio, is_alert:boolean, scored_out_of_sample:boolean, layer_source |

### 5.5 Postgres `analytics_db` (copie JDBC pour Superset et le dashboard)
- schéma `analytics` : `gold_dim_asset`, `gold_dim_time`, `gold_dim_risk_level`, `gold_fact_market_windows` (mêmes colonnes que 5.4) ;
- schéma `serving` :
  - `latest_windows` : dernières fenêtres du speed avec scores (symbol, window_start, close, volume, vwap, return_1m, return_5m, volume_zscore_30m, buy_pressure_ratio, realized_vol_15m, avg_spread_bps, avg_orderbook_imbalance, pump_score, predicted_vol_5m, category, market_session) ;
  - `realtime_alerts` : alertes des 24 dernières heures, colonnes de 5.2 ;
  - `latest_windows_stg`, `realtime_alerts_stg` : tables de travail du Speed Layer (rafraîchissement atomique), **ne pas lire** ;
  - surveillance (`src/observability/monitor_pipeline.py`) : `monitoring_metrics` (historique : ts, check_name, scope, value, status `OK`\|`WARN`\|`CRIT`\|`NO_DATA`, warn_threshold, crit_threshold, detail), vue `monitoring_latest` (dernier relevé, mêmes colonnes), `monitoring_reference` (distribution de référence du train pour le PSI : feature, bin_idx, hi, expected_pct, built_at). Détails et requêtes Grafana : `docs/m2_surveillance.md`.
- Initialisation : `bash scripts/init_analytics_db.sh`. Rafraîchissement : `sync_gold_to_postgres.py` (schéma `analytics`, truncate + insert), `speed_streaming_job.py` (schéma `serving`, toutes les 10 s, remplacement en une transaction via table `_stg`), `monitor_pipeline.py` (à chaque relevé).

### 5.6 Ordre d'exécution Membre 3 (DAG)
`batch_gold_job` → `reconcile_gold_view` → `build_gold_cube` → `sync_gold_to_postgres` ; `speed_streaming_job` tourne en continu (service). Commandes exactes : `docs/m2_runbook.md`.
