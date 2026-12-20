"""Sondes : offsets Kafka (sans consommer ni valider d'offset) et état up/down des services."""
import socket
from urllib.parse import urlparse

import pandas as pd
import requests
from kafka import KafkaConsumer, TopicPartition

from app.data.result import Result, with_fallback
from app.data.sources import get_settings

PROBE_TIMEOUT_S = 2.5  # un broker éteint ne doit pas bloquer la page (mesuré : 7 s avec 6 s)
TOPICS = {"binance.trades.raw": "bronze/trades", "binance.orderbook.raw": "bronze/orderbook"}


def _offsets_frame() -> pd.DataFrame:
    """Offsets début/fin par partition. Consommateur sans groupe, sans auto-commit : aucun effet sur le broker."""
    c = KafkaConsumer(bootstrap_servers=get_settings().kafka_bootstrap, enable_auto_commit=False, group_id=None, request_timeout_ms=2000)
    try:
        rows = []
        for topic in TOPICS:
            parts = c.partitions_for_topic(topic) or set()
            tps = [TopicPartition(topic, p) for p in sorted(parts)]
            begin, end = c.beginning_offsets(tps), c.end_offsets(tps)
            rows += [{"topic": tp.topic, "partition": tp.partition, "begin": begin[tp], "end": end[tp], "messages": end[tp] - begin[tp]} for tp in tps]
        return pd.DataFrame(rows, columns=["topic", "partition", "begin", "end", "messages"])
    finally:
        c.close()


def fetch_offsets() -> Result:
    return with_fallback("kafka_offsets", _offsets_frame, timeout_s=PROBE_TIMEOUT_S)


def _tcp_up(host: str, port: int, timeout: float = 1.0) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def _http_up(url: str, timeout: float = 1.5) -> bool:
    try:
        return requests.get(url, timeout=timeout).status_code < 500
    except requests.RequestException:
        return False


def probe_services() -> Result:
    """État de chaque service par sonde réseau (jamais mis en cache comme du direct hors ligne)."""
    from datetime import datetime, timezone
    s = get_settings()
    kh, kp = s.kafka_bootstrap.rsplit(":", 1)
    checks = [("Postgres", "%s:%s" % (s.pg_host, s.pg_port), _tcp_up(s.pg_host, s.pg_port)), ("MinIO", s.minio_endpoint, _http_up(s.minio_endpoint + "/minio/health/live")),
              ("Kafka", s.kafka_bootstrap, _tcp_up(kh, int(kp))), ("MLflow", s.mlflow_url, _http_up(s.mlflow_url + "/health")),
              ("Marquez", s.marquez_url, _http_up(s.marquez_url + "/api/v1/namespaces")), ("Spark UI", s.spark_ui_url, _http_up(s.spark_ui_url))]
    df = pd.DataFrame([{"service": n, "status": "up" if ok else "down", "endpoint": urlparse(u).netloc or u} for n, u, ok in checks])
    return Result(data=df, source="live", as_of=datetime.now(timezone.utc))
