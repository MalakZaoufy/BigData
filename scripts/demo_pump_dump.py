"""Démo Pump & Dump réaliste : réutilise le simulateur de M1 en recalant son prix de base sur le prix de marché ACTUEL.

Pourquoi : scripts/simulate_pump_dump.py a des prix de base figés (ex. PEPE = 0.000021) alors que le marché est ailleurs
(ex. 0.0000034). Le « pump » part alors d'un prix 6x trop haut, puis les vrais trades reprennent : la bougie de la minute se
referme au prix réel, le rendement est ~0 et aucun détecteur sérieux ne doit alerter. Ici le pump part du vrai prix.

Usage (dans le conteneur d'ingestion, qui a Internet et kafka-python) :
  docker cp scripts/simulate_pump_dump.py cs-binance-ingestor:/tmp/simulate_pump_dump.py
  docker cp scripts/demo_pump_dump.py     cs-binance-ingestor:/tmp/demo_pump_dump.py
  docker exec cs-binance-ingestor python /tmp/demo_pump_dump.py --symbol PEPEUSDT --duration 16
"""
import argparse
import importlib.util
import json
import os
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
sim_path = os.path.join(HERE, "simulate_pump_dump.py")
spec = importlib.util.spec_from_file_location("sim", sim_path)
sim = importlib.util.module_from_spec(spec)
spec.loader.exec_module(sim)          # n'exécute pas le __main__ du simulateur


def live_price(symbol):
    """Dernier prix de marché Binance (API REST publique) d'un symbole."""
    url = "https://api.binance.com/api/v3/ticker/price?symbol=%s" % symbol
    with urllib.request.urlopen(url, timeout=10) as r:
        return float(json.loads(r.read())["price"])


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--symbol", default="PEPEUSDT")
    ap.add_argument("--duration", type=int, default=16)
    a = ap.parse_args()
    p = live_price(a.symbol.upper())
    print("[DEMO] prix de marché %s = %.10g (au lieu de %.10g dans le simulateur)" % (a.symbol, p, sim.BASE_PRICES.get(a.symbol.upper(), 0)))
    sim.BASE_PRICES[a.symbol.upper()] = p
    sim.simulate_pump_and_dump(a.symbol, a.duration)
