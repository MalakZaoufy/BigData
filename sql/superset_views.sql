-- ============================================================================
-- CryptoSentinel (Membre 3) — Schéma contractuel M2 + Vues BI Apache Superset
-- Base cible : analytics_db (schémas analytics & serving)
-- Idempotent : ne détruit aucune donnée existante produite par M2.
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS analytics;
CREATE SCHEMA IF NOT EXISTS serving;

-- 1. Tables contractuelles M2 (créées uniquement si absentes ; alignées sur docs/data_contracts.md §5)
CREATE TABLE IF NOT EXISTS analytics.gold_dim_asset (
    asset_key  INT  NOT NULL,
    symbol     TEXT NOT NULL,
    base_asset TEXT NOT NULL,
    category   TEXT NOT NULL,
    tier       TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS analytics.gold_dim_time (
    time_key       INT  NOT NULL,
    full_date      DATE NOT NULL,
    hour           INT  NOT NULL,
    day_of_week    INT  NOT NULL,
    day_name       TEXT NOT NULL,
    market_session TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS analytics.gold_dim_risk_level (
    risk_key   INT  NOT NULL,
    risk_label TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS analytics.gold_fact_market_windows (
    asset_key            INT              NOT NULL,
    time_key             INT              NOT NULL,
    risk_key             INT              NOT NULL,
    window_start         TIMESTAMP        NOT NULL,
    volume_usdt          DOUBLE PRECISION,
    vwap                 DOUBLE PRECISION,
    close                DOUBLE PRECISION,
    return_5m            DOUBLE PRECISION,
    realized_vol         DOUBLE PRECISION,
    predicted_vol        DOUBLE PRECISION,
    pump_score           DOUBLE PRECISION,
    volume_zscore_30m    DOUBLE PRECISION,
    buy_pressure_ratio   DOUBLE PRECISION,
    is_alert             BOOLEAN          NOT NULL DEFAULT FALSE,
    scored_out_of_sample BOOLEAN          NOT NULL DEFAULT FALSE,
    layer_source         TEXT
);

CREATE INDEX IF NOT EXISTS ix_fact_asset  ON analytics.gold_fact_market_windows (asset_key);
CREATE INDEX IF NOT EXISTS ix_fact_time   ON analytics.gold_fact_market_windows (time_key);
CREATE INDEX IF NOT EXISTS ix_fact_risk   ON analytics.gold_fact_market_windows (risk_key);
CREATE INDEX IF NOT EXISTS ix_fact_window ON analytics.gold_fact_market_windows (window_start);

CREATE TABLE IF NOT EXISTS serving.latest_windows (
    symbol                  TEXT             NOT NULL,
    window_start            TIMESTAMP        NOT NULL,
    close                   DOUBLE PRECISION,
    volume                  DOUBLE PRECISION,
    vwap                    DOUBLE PRECISION,
    return_1m               DOUBLE PRECISION,
    return_5m               DOUBLE PRECISION,
    volume_zscore_30m       DOUBLE PRECISION,
    buy_pressure_ratio      DOUBLE PRECISION,
    realized_vol_15m        DOUBLE PRECISION,
    avg_spread_bps          DOUBLE PRECISION,
    avg_orderbook_imbalance DOUBLE PRECISION,
    pump_score              DOUBLE PRECISION,
    predicted_vol_5m        DOUBLE PRECISION,
    category                TEXT,
    market_session          TEXT
);

CREATE TABLE IF NOT EXISTS serving.realtime_alerts (
    alert_id         TEXT      NOT NULL,
    symbol           TEXT      NOT NULL,
    window_start     TIMESTAMP NOT NULL,
    pump_score       DOUBLE PRECISION,
    predicted_vol_5m DOUBLE PRECISION,
    risk_level       TEXT      NOT NULL,
    reason           TEXT,
    created_at       TIMESTAMP NOT NULL,
    updated_at       TIMESTAMP NOT NULL
);

CREATE TABLE IF NOT EXISTS serving.gx_quality_metrics (
    run_ts_utc                TIMESTAMP        NOT NULL,
    suite_name                TEXT             NOT NULL,
    evaluated_expectations    INT              NOT NULL,
    successful_expectations   INT              NOT NULL,
    unsuccessful_expectations INT              NOT NULL,
    success_percent           DOUBLE PRECISION NOT NULL,
    success                   BOOLEAN          NOT NULL,
    source_file               TEXT             NOT NULL
);

CREATE TABLE IF NOT EXISTS serving.monitoring_metrics (
    ts             TIMESTAMP        NOT NULL,
    check_name     TEXT             NOT NULL,
    scope          TEXT             NOT NULL DEFAULT '',
    value          DOUBLE PRECISION,
    status         TEXT             NOT NULL,
    warn_threshold DOUBLE PRECISION,
    crit_threshold DOUBLE PRECISION,
    detail         TEXT
);

CREATE OR REPLACE VIEW serving.monitoring_latest AS
SELECT DISTINCT ON (check_name, scope)
    ts, check_name, scope, value, status, warn_threshold, crit_threshold, detail
FROM serving.monitoring_metrics
ORDER BY check_name, scope, ts DESC;

CREATE OR REPLACE VIEW serving.gx_quality_latest AS
SELECT DISTINCT ON (suite_name)
    run_ts_utc,
    suite_name,
    evaluated_expectations,
    successful_expectations,
    unsuccessful_expectations,
    success_percent,
    success,
    source_file
FROM serving.gx_quality_metrics
ORDER BY suite_name, run_ts_utc DESC;

-- 2. Vue analytique enrichie pour Superset (simplifie les filtres globaux Actif / Catégorie / Période)
CREATE OR REPLACE VIEW analytics.v_market_windows_enriched AS
SELECT
    f.window_start,
    t.full_date,
    t.hour,
    t.day_name,
    t.market_session,
    a.symbol,
    a.base_asset,
    a.category,
    a.tier,
    r.risk_key,
    r.risk_label,
    f.volume_usdt,
    f.vwap,
    f.close,
    f.return_5m,
    f.realized_vol,
    f.predicted_vol,
    ROUND((f.realized_vol  * 10000.0)::numeric, 3)::double precision AS realized_vol_bps,
    ROUND((f.predicted_vol * 10000.0)::numeric, 3)::double precision AS predicted_vol_bps,
    f.pump_score,
    f.volume_zscore_30m,
    f.buy_pressure_ratio,
    f.is_alert,
    CASE WHEN f.is_alert THEN 1 ELSE 0 END                           AS is_alert_int,
    CASE WHEN f.is_alert THEN 100.0 ELSE 0.0 END                     AS alert_rate_pct,
    f.scored_out_of_sample,
    f.layer_source
FROM analytics.gold_fact_market_windows f
JOIN analytics.gold_dim_asset      a ON f.asset_key = a.asset_key
JOIN analytics.gold_dim_time       t ON f.time_key  = t.time_key
JOIN analytics.gold_dim_risk_level r ON f.risk_key  = r.risk_key;

-- 3. Vue exportable des incidents pour Superset (inclut category pour le filtre global Catégorie)
CREATE OR REPLACE VIEW serving.v_realtime_alerts_export AS
SELECT
    ra.alert_id,
    ra.created_at,
    ra.window_start,
    ra.symbol,
    COALESCE(a.category, 'Inconnue')                                   AS category,
    ra.risk_level,
    ROUND(ra.pump_score::numeric, 3)::double precision                 AS pump_score,
    ROUND((ra.predicted_vol_5m * 10000.0)::numeric, 2)::double precision AS predicted_vol_bps,
    ra.reason
FROM serving.realtime_alerts ra
LEFT JOIN analytics.gold_dim_asset a ON ra.symbol = a.symbol;
