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