-- ============================================================================
-- CryptoSentinel (Membre 3) — Jeu de données d'aperçu local (dev_preview)
-- N'insère des lignes QUE si les tables sont vides afin de tester visuellement
-- Superset et Grafana sans avoir à lancer Spark localement.
-- Dès que `sync_gold_to_postgres.py` et `speed_streaming_job.py` (M2) tournent,
-- toutes ces données d'aperçu sont automatiquement remplacées par les vraies données.
-- ============================================================================

DO $$
BEGIN
    -- 1. Dimensions Gold (exactement alignées sur src/analytics/build_gold_cube.py)
    IF NOT EXISTS (SELECT 1 FROM analytics.gold_dim_asset LIMIT 1) THEN
        INSERT INTO analytics.gold_dim_asset (asset_key, symbol, base_asset, category, tier) VALUES
            (1, 'BTCUSDT',  'BTC',  'Large Cap', 'Tier 1 - Large Cap'),
            (2, 'ETHUSDT',  'ETH',  'Large Cap', 'Tier 1 - Large Cap'),
            (3, 'SOLUSDT',  'SOL',  'Altcoin',   'Tier 2 - Altcoin'),
            (4, 'XRPUSDT',  'XRP',  'Altcoin',   'Tier 2 - Altcoin'),
            (5, 'DOGEUSDT', 'DOGE', 'Memecoin',  'Tier 3 - Memecoin (risque élevé)'),
            (6, 'PEPEUSDT', 'PEPE', 'Memecoin',  'Tier 3 - Memecoin (risque élevé)'),
            (7, 'SHIBUSDT', 'SHIB', 'Memecoin',  'Tier 3 - Memecoin (risque élevé)');
    END IF;

    IF NOT EXISTS (SELECT 1 FROM analytics.gold_dim_risk_level LIMIT 1) THEN
        INSERT INTO analytics.gold_dim_risk_level (risk_key, risk_label) VALUES
            (1, 'Normal'),
            (2, 'Volatilité élevée'),
            (3, 'Suspicion Pump & Dump');
    END IF;

    IF NOT EXISTS (SELECT 1 FROM analytics.gold_dim_time LIMIT 1) THEN
        INSERT INTO analytics.gold_dim_time (time_key, full_date, hour, day_of_week, day_name, market_session)
        SELECT
            to_char(ts, 'YYYYMMDDHH24')::int AS time_key,
            ts::date                         AS full_date,
            EXTRACT(HOUR FROM ts)::int       AS hour,
            EXTRACT(ISODOW FROM ts)::int     AS day_of_week,
            CASE EXTRACT(ISODOW FROM ts)::int
                WHEN 1 THEN 'Lundi' WHEN 2 THEN 'Mardi' WHEN 3 THEN 'Mercredi'
                WHEN 4 THEN 'Jeudi' WHEN 5 THEN 'Vendredi' WHEN 6 THEN 'Samedi' ELSE 'Dimanche'
            END                              AS day_name,
            CASE
                WHEN EXTRACT(HOUR FROM ts)::int < 8  THEN 'Asie'
                WHEN EXTRACT(HOUR FROM ts)::int < 16 THEN 'Europe'
                ELSE 'US'
            END                              AS market_session
        FROM generate_series(
            date_trunc('hour', (now() AT TIME ZONE 'utc') - interval '14 days'),
            date_trunc('hour', (now() AT TIME ZONE 'utc')),
            interval '1 hour'
        ) AS ts;
    END IF;

    -- 2. Faits Gold d'aperçu (14 jours x 7 actifs x 1 point/heure = ~2 350 lignes légères)
    IF NOT EXISTS (SELECT 1 FROM analytics.gold_fact_market_windows LIMIT 1) THEN
        INSERT INTO analytics.gold_fact_market_windows (
            asset_key, time_key, risk_key, window_start, volume_usdt, vwap, close,
            return_5m, realized_vol, predicted_vol, pump_score, volume_zscore_30m,
            buy_pressure_ratio, is_alert, scored_out_of_sample, layer_source
        )
        SELECT
            a.asset_key,
            t.time_key,
            CASE
                WHEN raw_score >= 0.50 THEN 3
                WHEN rvol >= 0.0014    THEN 2
                ELSE 1
            END AS risk_key,
            (t.full_date + make_interval(hours => t.hour)) AS window_start,
            base_vol * (0.7 + 0.6 * abs(sin(t.time_key + a.asset_key))) AS volume_usdt,
            base_px  * (1.0 + 0.015 * sin((t.time_key + a.asset_key)::double precision / 7.0)) AS vwap,
            base_px  * (1.0 + 0.016 * sin((t.time_key + a.asset_key)::double precision / 7.0)) AS close,
            0.004 * sin((t.time_key::double precision * a.asset_key) / 5.0) AS return_5m,
            rvol AS realized_vol,
            GREATEST(0.0001, rvol * (0.92 + 0.14 * cos((t.time_key + a.asset_key)::double precision / 3.0))) AS predicted_vol,
            raw_score AS pump_score,
            CASE WHEN raw_score >= 0.50 THEN 3.2 + (raw_score * 2.1) ELSE 0.4 + abs(sin(t.time_key)) * 1.4 END AS volume_zscore_30m,
            CASE WHEN raw_score >= 0.50 THEN 0.72 + (raw_score * 0.2) ELSE 0.45 + 0.15 * abs(cos(t.time_key)) END AS buy_pressure_ratio,
            (raw_score >= 0.50) AS is_alert,
            ((t.full_date + make_interval(hours => t.hour)) >= (now() AT TIME ZONE 'utc') - interval '7 days') AS scored_out_of_sample,
            'dev_preview' AS layer_source
        FROM analytics.gold_dim_asset a
        CROSS JOIN analytics.gold_dim_time t
        CROSS JOIN LATERAL (
            SELECT
                CASE a.symbol
                    WHEN 'BTCUSDT'  THEN 96500.0 WHEN 'ETHUSDT'  THEN 3450.0
                    WHEN 'SOLUSDT'  THEN 215.0   WHEN 'XRPUSDT'  THEN 2.35
                    WHEN 'DOGEUSDT' THEN 0.39    WHEN 'PEPEUSDT' THEN 0.000021
                    ELSE 0.000028
                END AS base_px,
                CASE a.category
                    WHEN 'Large Cap' THEN 42000000.0
                    WHEN 'Altcoin'   THEN 14000000.0
                    ELSE 7500000.0
                END AS base_vol,
                CASE a.category
                    WHEN 'Large Cap' THEN 0.00045 + 0.00030 * abs(sin(t.time_key::double precision / 11.0))
                    WHEN 'Altcoin'   THEN 0.00075 + 0.00045 * abs(sin(t.time_key::double precision / 9.0))
                    ELSE 0.00110 + 0.00065 * abs(sin(t.time_key::double precision / 7.0))
                END AS rvol,
                CASE
                    WHEN a.category = 'Memecoin' AND t.market_session = 'US'     AND ((t.time_key + a.asset_key * 3) % 17 = 0) THEN 0.78
                    WHEN a.category = 'Memecoin' AND t.market_session = 'Asie'   AND ((t.time_key + a.asset_key * 5) % 23 = 0) THEN 0.64
                    WHEN a.category = 'Altcoin'  AND t.market_session = 'US'     AND ((t.time_key + a.asset_key * 7) % 31 = 0) THEN 0.58
                    WHEN a.category = 'Large Cap' AND t.market_session = 'Europe' AND ((t.time_key + a.asset_key * 2) % 53 = 0) THEN 0.53
                    ELSE 0.08 + 0.25 * abs(sin((t.time_key::double precision * 7.0 + a.asset_key)))
                END AS raw_score
        ) s;
    END IF;

    -- 3. Fenêtres temps réel d'aperçu (120 dernières minutes pour Grafana Live Radar)
    IF NOT EXISTS (SELECT 1 FROM serving.latest_windows LIMIT 1) THEN
        INSERT INTO serving.latest_windows (
            symbol, window_start, close, volume, vwap, return_1m, return_5m,
            volume_zscore_30m, buy_pressure_ratio, realized_vol_15m,
            avg_spread_bps, avg_orderbook_imbalance, pump_score, predicted_vol_5m,
            category, market_session
        )
        SELECT
            a.symbol,
            ts AS window_start,
            base_px * (1.0 + 0.006 * sin(EXTRACT(EPOCH FROM ts) / 180.0 + a.asset_key)) AS close,
            150000.0 * (1.0 + abs(cos(EXTRACT(EPOCH FROM ts) / 120.0))) AS volume,
            base_px * (1.0 + 0.005 * sin(EXTRACT(EPOCH FROM ts) / 180.0 + a.asset_key)) AS vwap,
            0.0012 * sin(EXTRACT(EPOCH FROM ts) / 90.0) AS return_1m,
            0.0028 * cos(EXTRACT(EPOCH FROM ts) / 180.0) AS return_5m,
            CASE WHEN a.symbol = 'PEPEUSDT' AND ts >= (now() AT TIME ZONE 'utc') - interval '5 minutes' THEN 4.35
                 WHEN a.symbol = 'DOGEUSDT' AND ts >= (now() AT TIME ZONE 'utc') - interval '8 minutes' THEN 2.85
                 ELSE 0.6 + abs(sin(EXTRACT(EPOCH FROM ts) / 240.0 + a.asset_key)) * 1.4 END AS volume_zscore_30m,
            CASE WHEN a.symbol = 'PEPEUSDT' AND ts >= (now() AT TIME ZONE 'utc') - interval '5 minutes' THEN 0.86
                 ELSE 0.48 + 0.14 * sin(EXTRACT(EPOCH FROM ts) / 150.0 + a.asset_key) END AS buy_pressure_ratio,
            0.0006 + 0.0005 * abs(sin(EXTRACT(EPOCH FROM ts) / 200.0 + a.asset_key)) AS realized_vol_15m,
            CASE a.category WHEN 'Large Cap' THEN 0.35 WHEN 'Altcoin' THEN 1.8 ELSE 4.9 END
                + 0.8 * abs(cos(EXTRACT(EPOCH FROM ts) / 120.0 + a.asset_key)) AS avg_spread_bps,
            CASE WHEN a.symbol = 'PEPEUSDT' AND ts >= (now() AT TIME ZONE 'utc') - interval '5 minutes' THEN 0.68
                 ELSE 0.35 * sin(EXTRACT(EPOCH FROM ts) / 160.0 + a.asset_key) END AS avg_orderbook_imbalance,
            CASE WHEN a.symbol = 'PEPEUSDT' AND ts >= (now() AT TIME ZONE 'utc') - interval '5 minutes' THEN 0.79
                 WHEN a.symbol = 'DOGEUSDT' AND ts >= (now() AT TIME ZONE 'utc') - interval '8 minutes' THEN 0.58
                 ELSE 0.14 + 0.22 * abs(sin(EXTRACT(EPOCH FROM ts) / 210.0 + a.asset_key)) END AS pump_score,
            0.00055 + 0.0004 * abs(cos(EXTRACT(EPOCH FROM ts) / 200.0 + a.asset_key)) AS predicted_vol_5m,
            a.category,
            CASE
                WHEN EXTRACT(HOUR FROM ts)::int < 8  THEN 'Asie'
                WHEN EXTRACT(HOUR FROM ts)::int < 16 THEN 'Europe'
                ELSE 'US'
            END AS market_session
        FROM analytics.gold_dim_asset a
        CROSS JOIN generate_series(
            date_trunc('minute', (now() AT TIME ZONE 'utc') - interval '119 minutes'),
            date_trunc('minute', (now() AT TIME ZONE 'utc')),
            interval '1 minute'
        ) AS ts
        CROSS JOIN LATERAL (
            SELECT CASE a.symbol
                WHEN 'BTCUSDT'  THEN 96500.0 WHEN 'ETHUSDT'  THEN 3450.0
                WHEN 'SOLUSDT'  THEN 215.0   WHEN 'XRPUSDT'  THEN 2.35
                WHEN 'DOGEUSDT' THEN 0.39    WHEN 'PEPEUSDT' THEN 0.000021
                ELSE 0.000028
            END AS base_px
        ) p;
    END IF;

    -- 4. Alertes temps réel d'aperçu (pour Journal des incidents Superset + Live Radar Grafana)
    IF NOT EXISTS (SELECT 1 FROM serving.realtime_alerts LIMIT 1) THEN
        INSERT INTO serving.realtime_alerts (
            alert_id, symbol, window_start, pump_score, predicted_vol_5m, risk_level, reason, created_at, updated_at
        ) VALUES
            ('demo_alert_0001', 'PEPEUSDT', (now() AT TIME ZONE 'utc') - interval '3 minutes',   0.79, 0.0018, 'Rouge',  'ML pump_score=0.79 & z_vol=4.35, buy_ratio=0.86 (dev_preview)', (now() AT TIME ZONE 'utc') - interval '2 minutes',  (now() AT TIME ZONE 'utc') - interval '2 minutes'),
            ('demo_alert_0002', 'DOGEUSDT', (now() AT TIME ZONE 'utc') - interval '7 minutes',   0.58, 0.0013, 'Orange', 'ML pump_score=0.58 & hausse volume inhabituelle (dev_preview)',  (now() AT TIME ZONE 'utc') - interval '6 minutes',  (now() AT TIME ZONE 'utc') - interval '6 minutes'),
            ('demo_alert_0003', 'SHIBUSDT', (now() AT TIME ZONE 'utc') - interval '42 minutes',  0.74, 0.0016, 'Rouge',  'ML pump_score=0.74 & pression acheteuse > 0.78 (dev_preview)',   (now() AT TIME ZONE 'utc') - interval '41 minutes', (now() AT TIME ZONE 'utc') - interval '41 minutes'),
            ('demo_alert_0004', 'SOLUSDT',  (now() AT TIME ZONE 'utc') - interval '95 minutes',  0.54, 0.0011, 'Orange', 'ML pump_score=0.54 (dev_preview)',                               (now() AT TIME ZONE 'utc') - interval '94 minutes', (now() AT TIME ZONE 'utc') - interval '94 minutes'),
            ('demo_alert_0005', 'PEPEUSDT', (now() AT TIME ZONE 'utc') - interval '180 minutes', 0.82, 0.0021, 'Rouge',  'ML pump_score=0.82 & z_vol=4.80 (dev_preview)',                  (now() AT TIME ZONE 'utc') - interval '179 minutes',(now() AT TIME ZONE 'utc') - interval '179 minutes');
    END IF;

    -- 5. Métriques GX d'aperçu (remplacées dès que export_gx_metrics.py tourne après GX)
    IF NOT EXISTS (SELECT 1 FROM serving.gx_quality_metrics LIMIT 1) THEN
        INSERT INTO serving.gx_quality_metrics (
            run_ts_utc, suite_name, evaluated_expectations, successful_expectations,
            unsuccessful_expectations, success_percent, success, source_file
        ) VALUES
            ((now() AT TIME ZONE 'utc'), 'suite_historical_klines', 5, 5, 0, 100.0, TRUE,  'dev_preview'),
            ((now() AT TIME ZONE 'utc'), 'suite_market_trades',     6, 6, 0, 100.0, TRUE,  'dev_preview'),
            ((now() AT TIME ZONE 'utc'), 'suite_orderbook',         5, 5, 0, 100.0, TRUE,  'dev_preview'),
            ((now() AT TIME ZONE 'utc'), '__ALL__',                16,16, 0, 100.0, TRUE,  'dev_preview');
    END IF;

    -- 6. Contrôles surveillance M2 d'aperçu (remplacés dès que monitor_pipeline.py tourne)
    IF NOT EXISTS (SELECT 1 FROM serving.monitoring_metrics LIMIT 1) THEN
        INSERT INTO serving.monitoring_metrics (
            ts, check_name, scope, value, status, warn_threshold, crit_threshold, detail
        ) VALUES
            ((now() AT TIME ZONE 'utc'), 'data_freshness_min',       'BTCUSDT',          1.0,   'OK',   5.0,   15.0,  'dev_preview'),
            ((now() AT TIME ZONE 'utc'), 'data_freshness_min',       'PEPEUSDT',         1.0,   'OK',   5.0,   15.0,  'dev_preview'),
            ((now() AT TIME ZONE 'utc'), 'alert_delay_p95_s',        '',                 54.0,  'OK',   120.0, 180.0, 'dev_preview (repere M2: 31-63 s)'),
            ((now() AT TIME ZONE 'utc'), 'batch_watermark_lag_h',    '',                 4.5,   'OK',   24.0,  72.0,  'dev_preview'),
            ((now() AT TIME ZONE 'utc'), 'speed_duplicates',         '',                 0.0,   'OK',   1.0,   1.0,   'dev_preview'),
            ((now() AT TIME ZONE 'utc'), 'symbols_covered_30m',      '',                 7.0,   'OK',   7.0,   4.0,   'dev_preview'),
            ((now() AT TIME ZONE 'utc'), 'max_null_rate',            '',                 0.0,   'OK',   0.2,   0.5,   'dev_preview'),
            ((now() AT TIME ZONE 'utc'), 'feature_psi',              'realized_vol_15m', 0.08,  'OK',   0.1,   0.25,  'dev_preview'),
            ((now() AT TIME ZONE 'utc'), 'feature_psi',              'volume_zscore_30m',0.06,  'OK',   0.1,   0.25,  'dev_preview'),
            ((now() AT TIME ZONE 'utc'), 'feature_psi',              'buy_pressure_ratio',0.12, 'WARN', 0.1,   0.25,  'dev_preview'),
            ((now() AT TIME ZONE 'utc'), 'model_production_age_days','cryptosentinel_pump_dump', 5.0, 'OK', 30.0, 90.0, 'dev_preview');
    END IF;
END $$;
