import asyncio
import json
import os
import time
from datetime import datetime, timezone
from kafka import KafkaProducer
import websockets

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
SYMBOLS = [
    s.strip().lower()
    for s in os.getenv(
        "BINANCE_SYMBOLS",
        "btcusdt,ethusdt,solusdt,xrpusdt,dogeusdt,pepeusdt,shibusdt",
    ).split(",")
    if s.strip()
]
ORDERBOOK_THROTTLE_SEC = float(os.getenv("ORDERBOOK_THROTTLE_SEC", "1.0"))

TOPIC_TRADES = "binance.trades.raw"
TOPIC_ORDERBOOK = "binance.orderbook.raw"

WS_ENDPOINTS = [
    "wss://data-stream.binance.vision/stream?streams=",
    "wss://stream.binance.com:9443/stream?streams=",
]


def create_producer() -> KafkaProducer:
    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP,
                key_serializer=lambda k: k.encode("utf-8"),
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                acks="1",
                linger_ms=20,
            )
            print(f"[INFO] Connecté à Kafka sur {KAFKA_BOOTSTRAP}", flush=True)
            return producer
        except Exception as exc:
            print(f"[WARN] Kafka pas encore prêt ({exc}), nouvelle tentative dans 3s...", flush=True)
            time.sleep(3)


def build_stream_path() -> str:
    streams = []
    for sym in SYMBOLS:
        streams.append(f"{sym}@aggTrade")
        streams.append(f"{sym}@bookTicker")
    return "/".join(streams)


async def consume_binance():
    producer = create_producer()
    stream_path = build_stream_path()
    last_book_sent = {}
    trade_count = 0
    book_count = 0
    last_log_time = time.time()
    endpoint_idx = 0

    while True:
        ws_url = WS_ENDPOINTS[endpoint_idx % len(WS_ENDPOINTS)] + stream_path
        try:
            print(f"[INFO] Connexion au WebSocket Binance ({len(SYMBOLS)} paires) : {ws_url[:75]}...", flush=True)
            async with websockets.connect(ws_url, ping_interval=20, ping_timeout=20) as ws:
                print("[INFO] Flux WebSocket Binance actif ! Ingestion vers Kafka en cours...", flush=True)
                async for raw_msg in ws:
                    now_iso = datetime.now(timezone.utc).isoformat()
                    now_ms = int(time.time() * 1000)
                    envelope = json.loads(raw_msg)
                    stream_name = envelope.get("stream", "")
                    data = envelope.get("data", {})

                    if stream_name.endswith("@aggTrade"):
                        symbol = data["s"]
                        payload = {
                            "event_type": "aggTrade",
                            "symbol": symbol,
                            "trade_id": int(data["a"]),
                            "price": float(data["p"]),
                            "quantity": float(data["q"]),
                            "is_buyer_maker": bool(data["m"]),
                            "event_time_ms": int(data["E"]),
                            "trade_time_ms": int(data["T"]),
                            "ingestion_ts": now_iso,
                            "source_system": "binance_ws",
                        }
                        producer.send(TOPIC_TRADES, key=symbol, value=payload)
                        trade_count += 1

                    elif stream_name.endswith("@bookTicker"):
                        symbol = data["s"]
                        now_sec = time.time()
                        # Throttling intelligent : max 1 snapshot / ORDERBOOK_THROTTLE_SEC par symbole
                        if now_sec - last_book_sent.get(symbol, 0) < ORDERBOOK_THROTTLE_SEC:
                            continue
                        last_book_sent[symbol] = now_sec
                        payload = {
                            "event_type": "bookTicker",
                            "symbol": symbol,
                            "update_id": int(data["u"]),
                            "best_bid_price": float(data["b"]),
                            "best_bid_qty": float(data["B"]),
                            "best_ask_price": float(data["a"]),
                            "best_ask_qty": float(data["A"]),
                            "event_time_ms": now_ms,
                            "ingestion_ts": now_iso,
                            "source_system": "binance_ws",
                        }
                        producer.send(TOPIC_ORDERBOOK, key=symbol, value=payload)
                        book_count += 1

                    if time.time() - last_log_time >= 15:
                        print(
                            f"[STATS 15s] Trades envoyés: {trade_count} | Orderbook snapshots: {book_count}",
                            flush=True,
                        )
                        trade_count = 0
                        book_count = 0
                        last_log_time = time.time()

        except Exception as exc:
            print(f"[WARN] Coupure WebSocket ({exc}). Bascule/reconnexion dans 5s...", flush=True)
            endpoint_idx += 1
            await asyncio.sleep(5)


if __name__ == "__main__":
    asyncio.run(consume_binance())