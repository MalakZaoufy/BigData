"""Accès Postgres `analytics_db` en LECTURE SEULE (rôle de l'utilisateur du .env, transactions read-only, requêtes paramétrées).
Chaque fetch_*() renvoie un Result (live -> snapshot -> empty) et ne lève jamais."""
from datetime import datetime
from typing import Callable, Optional, Sequence

import pandas as pd
import psycopg2

from app.data.result import Result, with_fallback
from app.data.sources import get_settings

SYMBOLS = ("BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "DOGEUSDT", "PEPEUSDT", "SHIBUSDT")
LEVELS = ("Vert", "Orange", "Rouge")


def query(sql: str, params: Sequence = (), timeout_ms: int = 5000) -> pd.DataFrame:
    """Exécute un SELECT paramétré dans une session read-only avec statement_timeout."""
    s = get_settings()
    conn = psycopg2.connect(host=s.pg_host, port=s.pg_port, dbname=s.pg_db, user=s.pg_user, password=s.pg_password, connect_timeout=2,
                            options="-c default_transaction_read_only=on -c statement_timeout=%d" % timeout_ms)
    try:
        conn.set_session(readonly=True, autocommit=True)
        with conn.cursor() as cur:
            cur.execute(sql, tuple(params))
            cols = [c[0] for c in cur.description]
            return pd.DataFrame(cur.fetchall(), columns=cols)
    finally:
        conn.close()


def _utc(series: pd.Series) -> pd.Series:
    return pd.to_datetime(series, utc=True)


def _fetch(name: str, fn: Callable[[], pd.DataFrame], ts_col: Optional[str] = None, timeout_s: float = 3.0) -> Result:
    """with_fallback + horodatage de la donnée la plus récente (colonnes Postgres naïves = UTC)."""
    r = with_fallback(name, fn, timeout_s=timeout_s)
    if isinstance(r.data, pd.DataFrame) and ts_col and ts_col in r.data and not r.data.empty:
        ts = _utc(r.data[ts_col]).max()
        r.data_ts = None if pd.isna(ts) else ts.to_pydatetime()
    return r


def fetch_latest_windows() -> Result:
    return _fetch("latest_windows", lambda: query("SELECT * FROM serving.latest_windows ORDER BY symbol, window_start"), "window_start")


def fetch_candles(symbol: str, minutes: int = 120) -> Result:
    """Clôture et volume 1 min d'un symbole (latest_windows n'a pas d'OHLC). Fenêtre ancrée sur la dernière donnée du symbole."""
    if symbol not in SYMBOLS:
        return Result(error="symbole inconnu")
    sql = ("SELECT window_start, close, vwap, volume, return_1m, pump_score FROM serving.latest_windows WHERE symbol = %s "
           "AND window_start >= (SELECT max(window_start) FROM serving.latest_windows WHERE symbol = %s) - make_interval(mins => %s) ORDER BY window_start")
    return _fetch("candles_%s" % symbol, lambda: query(sql, (symbol, symbol, int(minutes))), "window_start")


def _filter_alerts(df: pd.DataFrame, symbols: Sequence[str], levels: Sequence[str]) -> pd.DataFrame:
    return df[df["symbol"].isin(symbols) & df["risk_level"].isin(levels)]


def fetch_alerts(hours: int = 24, symbols: Sequence[str] = SYMBOLS, levels: Sequence[str] = LEVELS) -> Result:
    """Alertes des `hours` heures précédant la dernière alerte de la table (la table peut être ancienne : le bandeau le signale)."""
    sql = ("SELECT alert_id, symbol, window_start, pump_score, predicted_vol_5m, risk_level, reason, created_at, updated_at FROM serving.realtime_alerts "
           "WHERE symbol = ANY(%s) AND risk_level = ANY(%s) AND created_at >= (SELECT max(created_at) FROM serving.realtime_alerts) - make_interval(hours => %s) "
           "ORDER BY created_at DESC")
    r = _fetch("alerts", lambda: query(sql, (list(symbols), list(levels), int(hours))), "created_at")
    if r.source == "snapshot" and isinstance(r.data, pd.DataFrame):
        r.data = _filter_alerts(r.data, symbols, levels)
    return r


def fetch_window_features(symbol: str, window_start) -> Result:
    """Features de la fenêtre d'une alerte (si elle est encore dans serving.latest_windows : dernières 120 min)."""
    if symbol not in SYMBOLS:
        return Result(error="symbole inconnu")
    sql = ("SELECT symbol, window_start, close, return_1m, return_5m, volume_zscore_30m, buy_pressure_ratio, realized_vol_15m, avg_orderbook_imbalance, pump_score "
           "FROM serving.latest_windows WHERE symbol = %s AND window_start = %s")
    return with_fallback("window_features_%s_%s" % (symbol, pd.Timestamp(window_start).strftime("%Y%m%d%H%M")), lambda: query(sql, (symbol, pd.Timestamp(window_start).to_pydatetime())))


def fetch_alert_delay(live_max_s: int = 300) -> Result:
    """Délai de détection : seules les alertes « live » (délai <= live_max_s) comptent ; les autres sont des rejeux (docs/m2_surveillance.md)."""
    sql = ("WITH d AS (SELECT extract(epoch FROM created_at - window_start) AS delay FROM serving.realtime_alerts "
           "WHERE created_at >= (SELECT max(created_at) FROM serving.realtime_alerts) - interval '24 hours') "
           "SELECT count(*) FILTER (WHERE delay <= %s) AS live_n, count(*) FILTER (WHERE delay > %s) AS replayed_n, "
           "percentile_cont(0.5) WITHIN GROUP (ORDER BY delay) FILTER (WHERE delay <= %s) AS p50_s, "
           "percentile_cont(0.95) WITHIN GROUP (ORDER BY delay) FILTER (WHERE delay <= %s) AS p95_s FROM d")
    return _fetch("alert_delay", lambda: query(sql, (live_max_s,) * 4))


_JOIN = ("FROM analytics.gold_fact_market_windows f JOIN analytics.gold_dim_asset a ON f.asset_key = a.asset_key "
         "JOIN analytics.gold_dim_time t ON f.time_key = t.time_key JOIN analytics.gold_dim_risk_level r ON f.risk_key = r.risk_key")


def _where(oos_only: bool) -> str:
    return " WHERE f.scored_out_of_sample" if oos_only else ""


def fetch_olap_cube(oos_only: bool = True) -> Result:
    """CUBE catégorie x session x niveau de risque (équivalent Postgres de Q1/Q5 de sql/analytics_cube_queries.sql)."""
    sql = ("SELECT COALESCE(a.category, 'TOUS') AS categorie, COALESCE(t.market_session, 'TOUS') AS session, COALESCE(r.risk_label, 'TOUS') AS niveau_risque, "
           "GROUPING(a.category) AS g1, GROUPING(t.market_session) AS g2, GROUPING(r.risk_label) AS g3, COUNT(*) AS fenetres, "
           "SUM(CASE WHEN f.is_alert THEN 1 ELSE 0 END) AS alertes, AVG(f.realized_vol) AS vol_realisee, AVG(f.predicted_vol) AS vol_predite "
           + _JOIN + _where(oos_only) + " GROUP BY CUBE (a.category, t.market_session, r.risk_label)")
    return _fetch("olap_cube_%s" % ("oos" if oos_only else "all"), lambda: query(sql, timeout_ms=30000), timeout_s=30)


def fetch_olap_rollup(oos_only: bool = True) -> Result:
    """ROLLUP catégorie > actif : volume, volatilité, alertes (Q2)."""
    sql = ("SELECT COALESCE(a.category, 'TOTAL GÉNÉRAL') AS categorie, COALESCE(a.symbol, 'sous-total') AS actif, GROUPING(a.category) AS g1, GROUPING(a.symbol) AS g2, "
           "SUM(f.volume_usdt) AS volume_usdt, AVG(f.realized_vol) AS vol_realisee, SUM(CASE WHEN f.is_alert THEN 1 ELSE 0 END) AS alertes, COUNT(*) AS fenetres "
           + _JOIN + _where(oos_only) + " GROUP BY ROLLUP (a.category, a.symbol) ORDER BY g1, categorie, g2, actif")
    return _fetch("olap_rollup_%s" % ("oos" if oos_only else "all"), lambda: query(sql, timeout_ms=30000), timeout_s=30)


def fetch_olap_rank(oos_only: bool = True, top: int = 10) -> Result:
    """Classement RANK() des actifs x sessions par taux d'alerte (Q4)."""
    sql = ("WITH base AS (SELECT a.symbol, a.category, t.market_session, COUNT(*) AS fenetres, SUM(CASE WHEN f.is_alert THEN 1 ELSE 0 END) AS alertes, AVG(f.pump_score) AS score_moyen "
           + _JOIN + _where(oos_only) + " GROUP BY a.symbol, a.category, t.market_session) "
           "SELECT RANK() OVER (ORDER BY alertes * 1.0 / fenetres DESC) AS rang, symbol, category, market_session, fenetres, alertes, "
           "100.0 * alertes / fenetres AS pct_alertes, score_moyen FROM base ORDER BY rang LIMIT %s")
    return _fetch("olap_rank_%s" % ("oos" if oos_only else "all"), lambda: query(sql, (int(top),), timeout_ms=30000), timeout_s=30)


def fetch_olap_layers() -> Result:
    """Comparaison batch / speed : fenêtres, alertes, score moyen par couche."""
    sql = ("SELECT layer_source, COUNT(*) AS fenetres, SUM(CASE WHEN is_alert THEN 1 ELSE 0 END) AS alertes, AVG(pump_score) AS score_moyen, "
           "MIN(window_start) AS debut, MAX(window_start) AS fin FROM analytics.gold_fact_market_windows GROUP BY layer_source ORDER BY layer_source")
    return _fetch("olap_layers", lambda: query(sql, timeout_ms=30000), "fin", timeout_s=30)


def fetch_monitoring_latest() -> Result:
    return _fetch("monitoring_latest", lambda: query("SELECT ts, check_name, scope, value, status, warn_threshold, crit_threshold, detail FROM serving.monitoring_latest "
                                                     "ORDER BY CASE status WHEN 'CRIT' THEN 0 WHEN 'WARN' THEN 1 WHEN 'NO_DATA' THEN 2 ELSE 3 END, check_name, scope"), "ts")


def fetch_monitoring_history(check_name: str, scope: str = "", days: int = 30) -> Result:
    sql = ("SELECT ts, value, status FROM serving.monitoring_metrics WHERE check_name = %s AND scope = %s "
           "AND ts >= (SELECT max(ts) FROM serving.monitoring_metrics) - make_interval(days => %s) ORDER BY ts")
    return _fetch("monitoring_history_%s_%s" % (check_name, scope or "all"), lambda: query(sql, (check_name, scope, int(days))), "ts")


def fetch_gx_quality() -> Result:
    """Qualité Great Expectations (la colonne source_file permet d'identifier un jeu d'aperçu `dev_preview`)."""
    return _fetch("gx_quality", lambda: query("SELECT run_ts_utc, suite_name, evaluated_expectations, successful_expectations, unsuccessful_expectations, success_percent, success, source_file "
                                              "FROM serving.gx_quality_latest ORDER BY suite_name"), "run_ts_utc")


def speed_lag(latest: pd.DataFrame, now: datetime) -> pd.DataFrame:
    """Retard du speed layer par symbole = `now` − début de la dernière fenêtre 1 min (inclut donc la durée de la fenêtre : ~60 s au mieux)."""
    if latest is None or latest.empty:
        return pd.DataFrame(columns=["symbol", "last_window", "lag_s"])
    last = latest.groupby("symbol")["window_start"].max().reset_index(name="last_window")
    ref = pd.Timestamp(now).tz_convert("UTC").tz_localize(None)
    last["lag_s"] = (ref - pd.to_datetime(last["last_window"])).dt.total_seconds()
    return last[["symbol", "last_window", "lag_s"]]
