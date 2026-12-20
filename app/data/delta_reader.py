"""Lecture SEULE des tables Delta sur MinIO (liste blanche de chemins ; jamais les buffers ni les checkpoints)."""
import os
from datetime import datetime, timezone
from typing import Any, Optional

import pandas as pd
import pyarrow as pa
import pyarrow.dataset as pads
from deltalake import DeltaTable

from app.data.result import Result, with_fallback
from app.data.sources import get_settings

BUCKET = "lakehouse"
ALLOWED = frozenset({
    "bronze/trades", "bronze/orderbook", "bronze/historical_klines", "bronze/cdc_traders",
    "silver/trades", "silver/orderbook", "silver/historical_klines_1m",
    "gold/_batch_watermark", "gold/gold_market_windows", "gold/gold_speed_windows", "gold/gold_speed_bars", "gold/gold_market_unified",
    "gold/ml_training_set", "gold/gold_fact_market_windows", "gold/gold_realtime_alerts", "gold/gdpr_audit_log", "gold/gdpr_retention_log",
})
FORBIDDEN_PARTS = ("speed_trades_buffer", "speed_orderbook_buffer", "_checkpoints", "checkpoints", "..")
LAYERS = [("Bronze · trades", "bronze/trades"), ("Bronze · orderbook", "bronze/orderbook"), ("Silver · trades", "silver/trades"),
          ("Silver · klines 1 min", "silver/historical_klines_1m"), ("Gold · batch", "gold/gold_market_windows"), ("Gold · speed", "gold/gold_speed_windows"),
          ("Gold · unifié", "gold/gold_market_unified"), ("Gold · jeu d'entraînement ML", "gold/ml_training_set")]


def check_allowed(path: str) -> None:
    """Refuse tout chemin hors liste blanche ou touchant buffers/checkpoints."""
    if any(p in path for p in FORBIDDEN_PARTS) or path not in ALLOWED:
        raise PermissionError("chemin Delta non autorisé : %s" % path)


def _options() -> dict:
    s = get_settings()
    return {"AWS_ACCESS_KEY_ID": s.minio_key, "AWS_SECRET_ACCESS_KEY": s.minio_secret, "AWS_ENDPOINT_URL": s.minio_endpoint,
            "AWS_ALLOW_HTTP": "true", "AWS_REGION": os.environ.get("AWS_REGION", "us-east-1"),
            "connect_timeout": "1s", "timeout": "5s", "max_retries": "0", "retry_timeout": "2s"}


def _table(path: str) -> DeltaTable:
    check_allowed(path)
    return DeltaTable("s3://%s/%s" % (BUCKET, path), storage_options=_options())


def _read_table(path: str, columns: Optional[list] = None, filter: Optional[Any] = None) -> pd.DataFrame:
    return _table(path).to_pyarrow_dataset().to_table(columns=columns, filter=filter).to_pandas()


def lag_hours(watermark: datetime, ref: Optional[datetime] = None) -> float:
    """Retard en heures entre le watermark batch et `ref` (maintenant par défaut)."""
    return ((ref or datetime.now(timezone.utc)) - watermark).total_seconds() / 3600


def fetch_table_stats(path: str) -> Result:
    """{rows, version, files, last_commit} d'une table, depuis le journal Delta (aucune donnée lue)."""
    def live():
        t = _table(path)
        acts = pa.table(t.get_add_actions(flatten=True)).to_pandas()
        hist = list(t.history(1))  # deltalake 1.x renvoie un générateur
        ts = hist[0].get("timestamp") if hist else None
        return {"path": path, "rows": int(acts["num_records"].sum()), "version": t.version(), "files": int(len(acts)),
                "last_commit": datetime.fromtimestamp(ts / 1000, tz=timezone.utc).isoformat() if ts else None}
    return with_fallback("delta_stats_" + path.replace("/", "_"), live, timeout_s=8)


def fetch_layer_volumes() -> Result:
    """Volumes par couche (une ligne par table de LAYERS) ; une table absente donne rows = NaN."""
    def live():
        rows = []
        last_error: Optional[Exception] = None
        for label, path in LAYERS:
            try:
                t = _table(path)
                acts = pa.table(t.get_add_actions(flatten=True)).to_pandas()
                rows.append({"couche": label, "table": path, "lignes": int(acts["num_records"].sum()), "version": t.version(), "fichiers": int(len(acts))})
            except PermissionError:
                raise
            except Exception as exc:  # noqa: BLE001 - table absente : visible dans l'UI
                last_error = exc
                rows.append({"couche": label, "table": path, "lignes": float("nan"), "version": float("nan"), "fichiers": float("nan")})
        if last_error is not None and len(rows) == sum(1 for r in rows if pd.isna(r["lignes"])):
            raise last_error  # aucune table lisible : MinIO est injoignable, pas « 8 tables absentes » -> repli instantané
        return pd.DataFrame(rows)
    return with_fallback("layer_volumes", live, timeout_s=15)


def fetch_watermark() -> Result:
    """Dernier run batch : {watermark_ts, computed_at, rows_total} (ISO UTC). Le retard se calcule à l'affichage."""
    def live():
        df = _read_table("gold/_batch_watermark")
        last = df.sort_values("computed_at").iloc[-1]
        return {"watermark_ts": pd.Timestamp(last["watermark_ts"]).tz_convert("UTC").isoformat(), "computed_at": pd.Timestamp(last["computed_at"]).tz_convert("UTC").isoformat(),
                "rows_total": int(last["rows_total"]), "runs": int(len(df))}
    return with_fallback("batch_watermark", live, timeout_s=8)


def fetch_ohlc(symbol: str, minutes: int = 120) -> Result:
    """Chandeliers 1 min d'un symbole depuis gold_speed_windows (ancrés sur la dernière fenêtre du symbole)."""
    def live():
        df = _read_table("gold/gold_speed_windows", columns=["symbol", "window_start", "open", "high", "low", "close", "volume"], filter=pads.field("symbol") == symbol)
        df = df.sort_values("window_start")
        if df.empty:
            return df
        return df[df["window_start"] >= df["window_start"].max() - pd.Timedelta(minutes=int(minutes))]
    r = with_fallback("ohlc_%s" % symbol, live, timeout_s=8)
    if isinstance(r.data, pd.DataFrame) and not r.data.empty:
        r.data_ts = pd.to_datetime(r.data["window_start"], utc=True).max().to_pydatetime()
    return r


_GROUP_COLUMNS = ("action", "status", "operation", "table_name", "layer", "dry_run")
_TS_COLUMNS = ("ts", "timestamp", "executed_at", "executed_at_utc", "run_ts", "event_ts", "created_at")


def fetch_gdpr_aggregates(path: str) -> Result:
    """Agrégats d'un journal RGPD (audit/rétention) : lignes, répartition par action, dernier horodatage. Jamais de ligne brute ni d'identifiant."""
    def live():
        df = _read_table(path)
        out: dict = {"rows": int(len(df))}
        for c in _GROUP_COLUMNS:
            if c in df:
                out["by_" + c] = {str(k): int(v) for k, v in df[c].value_counts().items()}
        if "rows_deleted" in df:
            out["rows_deleted_total"] = int(df["rows_deleted"].sum())
        for c in _TS_COLUMNS:
            if c in df and len(df):
                out["last_" + c] = pd.to_datetime(df[c], utc=True).max().isoformat()
                break
        return out
    return with_fallback("gdpr_" + path.replace("/", "_"), live, timeout_s=8)
