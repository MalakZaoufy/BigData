"""Exporte les colonnes de toutes les tables Delta Gold en JSON (entrée de scripts/check_doc_consistency.py).

  docker exec cs-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark-apps/scripts/dump_gold_schemas.py
"""
import argparse
import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))

from pyspark.sql import SparkSession  # noqa: E402

from common import config as cfg  # noqa: E402

TABLES = ["gold_speed_bars", "gold_market_windows", "gold_speed_windows", "gold_speed_orderbook_1m", "gold_market_unified", "gold_realtime_alerts", "ml_training_set",
          "gold_dim_asset", "gold_dim_time", "gold_dim_risk_level", "gold_fact_market_windows", "_batch_watermark"]


def main():
    ap = argparse.ArgumentParser(description="Écrit le schéma (colonnes) de chaque table Gold dans un fichier JSON.")
    ap.add_argument("--gold", default=cfg.GOLD, help="racine Delta de la couche Gold")
    ap.add_argument("--out", default="/opt/spark-apps/data/_gold_schemas.json", help="fichier JSON de sortie")
    args = ap.parse_args()
    spark = SparkSession.builder.appName("dump-gold-schemas").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    out = {t: spark.read.format("delta").load("%s/%s" % (args.gold, t)).columns for t in TABLES}
    with open(args.out, "w", encoding="utf-8") as fh:
        json.dump(out, fh, ensure_ascii=False, indent=1)
    print("[OK] %d tables -> %s" % (len(out), args.out))
    spark.stop()


if __name__ == "__main__":
    main()
