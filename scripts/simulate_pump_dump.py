import argparse
import json
import os
import random
import time
from datetime import datetime, timezone
from kafka import KafkaProducer

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC_TRADES = "binance.trades.raw"
TOPIC_ORDERBOOK = "binance.orderbook.raw"

BASE_PRICES = {
    "BTCUSDT": 95000.0,
    "ETHUSDT": 3500.0,
    "SOLUSDT": 220.0,
    "XRPUSDT": 1.40,
    "DOGEUSDT": 0.40,
    "PEPEUSDT": 0.000021,
    "SHIBUSDT": 0.000028,
}


def get_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        key_serializer=lambda k: (k or "UNKNOWN").encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )


def simulate_pump_and_dump(symbol: str, duration_sec: int = 20):
    producer = get_producer()
    symbol = symbol.upper()
    base_price = BASE_PRICES.get(symbol, 1.0)
    trade_id_base = int(time.time() * 1000)

    pump_sec = duration_sec // 2
    dump_sec = duration_sec - pump_sec

    print(f"[SIMULATEUR] Démarrage d'un scénario Pump & Dump sur {symbol} ({duration_sec}s)...")
    price = base_price

    # PHASE 1 : PUMP (hausse rapide +8%, volume x10, 90% achats agressifs, carnet acheteur massif)
    print(f"  -> Phase 1 : PUMP ({pump_sec}s) — explosion volume + pression acheteuse")
    for sec in range(pump_sec):
        price *= 1.0 + random.uniform(0.005, 0.010)
        now_ms = int(time.time() * 1000)
        now_iso = datetime.now(timezone.utc).isoformat()

        # 12 trades agressifs par seconde
        for j in range(12):
            trade_id_base += 1
            trade_msg = {
                "event_type": "aggTrade",
                "symbol": symbol,
                "trade_id": trade_id_base,
                "price": round(price * random.uniform(0.999, 1.002), 8),
                "quantity": round(random.uniform(5000, 25000) / base_price, 4),
                "is_buyer_maker": random.random() < 0.10,  # 90% d'achats agressifs (False)
                "event_time_ms": now_ms,
                "trade_time_ms": now_ms,
                "ingestion_ts": now_iso,
                "source_system": "simulator_pump_dump",
            }
            producer.send(TOPIC_TRADES, key=symbol, value=trade_msg)

        # Carnet très déséquilibré côté achat (bid_qty >> ask_qty)
        book_msg = {
            "event_type": "bookTicker",
            "symbol": symbol,
            "update_id": trade_id_base,
            "best_bid_price": round(price * 0.9995, 8),
            "best_bid_qty": round(500000 / base_price, 2),
            "best_ask_price": round(price * 1.0015, 8),
            "best_ask_qty": round(40000 / base_price, 2),
            "event_time_ms": now_ms,
            "ingestion_ts": now_iso,
            "source_system": "simulator_pump_dump",
        }
        producer.send(TOPIC_ORDERBOOK, key=symbol, value=book_msg)
        time.sleep(1)

    # PHASE 2 : DUMP (chute brutale, 90% ventes panique, spread écarté)
    print(f"  -> Phase 2 : DUMP ({dump_sec}s) — ventes massives et chute du prix")
    for sec in range(dump_sec):
        price *= 1.0 - random.uniform(0.006, 0.012)
        now_ms = int(time.time() * 1000)
        now_iso = datetime.now(timezone.utc).isoformat()

        for j in range(12):
            trade_id_base += 1
            trade_msg = {
                "event_type": "aggTrade",
                "symbol": symbol,
                "trade_id": trade_id_base,
                "price": round(price * random.uniform(0.998, 1.001), 8),
                "quantity": round(random.uniform(6000, 30000) / base_price, 4),
                "is_buyer_maker": random.random() < 0.90,  # 90% de ventes agressives (True)
                "event_time_ms": now_ms,
                "trade_time_ms": now_ms,
                "ingestion_ts": now_iso,
                "source_system": "simulator_pump_dump",
            }
            producer.send(TOPIC_TRADES, key=symbol, value=trade_msg)

        book_msg = {
            "event_type": "bookTicker",
            "symbol": symbol,
            "update_id": trade_id_base,
            "best_bid_price": round(price * 0.9970, 8),
            "best_bid_qty": round(30000 / base_price, 2),
            "best_ask_price": round(price * 1.0030, 8),
            "best_ask_qty": round(600000 / base_price, 2),
            "event_time_ms": now_ms,
            "ingestion_ts": now_iso,
            "source_system": "simulator_pump_dump",
        }
        producer.send(TOPIC_ORDERBOOK, key=symbol, value=book_msg)
        time.sleep(1)

    producer.flush()
    producer.close()
    print(f"[OK] Scénario Pump & Dump injecté sur {symbol} (prix final: {price:.8f}) !")


def inject_bad_data():
    """Injecte des messages volontairement corrompus pour tester Great Expectations & Quarantaine."""
    producer = get_producer()
    now_ms = int(time.time() * 1000)
    now_iso = datetime.now(timezone.utc).isoformat()

    bad_trades = [
        # 1. Prix négatif (interdit)
        {
            "event_type": "aggTrade", "symbol": "BTCUSDT", "trade_id": 999990001,
            "price": -150.0, "quantity": 1.2, "is_buyer_maker": False,
            "event_time_ms": now_ms, "trade_time_ms": now_ms,
            "ingestion_ts": now_iso, "source_system": "bad_data_test",
        },
        # 2. Quantité nulle / négative (interdit)
        {
            "event_type": "aggTrade", "symbol": "ETHUSDT", "trade_id": 999990002,
            "price": 3500.0, "quantity": 0.0, "is_buyer_maker": True,
            "event_time_ms": now_ms, "trade_time_ms": now_ms,
            "ingestion_ts": now_iso, "source_system": "bad_data_test",
        },
        # 3. Symbole manquant / non autorisé
        {
            "event_type": "aggTrade", "symbol": "FAKECOIN", "trade_id": 999990003,
            "price": 10.0, "quantity": 5.0, "is_buyer_maker": False,
            "event_time_ms": now_ms, "trade_time_ms": now_ms,
            "ingestion_ts": now_iso, "source_system": "bad_data_test",
        },
    ]

    bad_book = {
        # 4. Carnet incohérent : best_ask < best_bid (spread négatif impossible !)
        "event_type": "bookTicker", "symbol": "BTCUSDT", "update_id": 999990004,
        "best_bid_price": 96000.0, "best_bid_qty": 2.0,
        "best_ask_price": 94000.0, "best_ask_qty": 3.0,
        "event_time_ms": now_ms, "ingestion_ts": now_iso,
        "source_system": "bad_data_test",
    }

    for msg in bad_trades:
        producer.send(TOPIC_TRADES, key=msg["symbol"], value=msg)
    producer.send(TOPIC_ORDERBOOK, key=bad_book["symbol"], value=bad_book)

    producer.flush()
    producer.close()
    print("[OK] 4 anomalies qualité injectées dans Kafka (pour test Great Expectations / Quarantaine) !")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Simulateur Pump & Dump et anomalies qualité")
    parser.add_argument("--symbol", default="PEPEUSDT", help="Paire cible (ex. PEPEUSDT)")
    parser.add_argument("--duration", type=int, default=16, help="Durée totale en secondes")
    parser.add_argument("--inject-bad-data", action="store_true", help="Injecte 4 messages invalides pour test GX")
    args = parser.parse_args()

    if args.inject_bad_data:
        inject_bad_data()
    else:
        simulate_pump_and_dump(args.symbol, args.duration)