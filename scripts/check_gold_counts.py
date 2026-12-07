"""Compte les lignes des tables Gold de M2 et cherche les doublons de clé (preuve d'idempotence).

Sortie : une ligne `[COUNT] table lignes=N doublons=D` par table, puis `[RESULT] OK|ECHEC`.
Code retour 0 si aucun doublon, 1 sinon.

Exécution :
  docker exec cs-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
      --driver-memory 768m --executor-memory 1g --total-executor-cores 2 /opt/spark-apps/scripts/check_gold_counts.py
"""
import argparse
import os
import sys

from pyspark.sql import SparkSession

# table -> colonnes de la clé fonctionnelle
TABLES = {
    "gold_market_windows": ["symbol", "window_start"],
    "gold_speed_windows": ["symbol", "window_start"],
    "gold_market_unified": ["symbol", "window_start"],
    "gold_fact_market_windows": ["asset_key", "window_start"],
    "gold_realtime_alerts": ["alert_id"],
    "ml_training_set": ["symbol", "window_start", "is_synthetic", "episode_id"],
}


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--gold", default=os.getenv("GOLD_PATH", "s3a://lakehouse/gold"), help="racine Delta de la couche Gold")
    ap.add_argument("--tables", nargs="*", default=list(TABLES), help="sous-ensemble de tables à contrôler")
    args = ap.parse_args()

    spark = SparkSession.builder.appName("check-gold-counts").config("spark.sql.session.timeZone", "UTC").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    ok = True
    for name in args.tables:
        try:
            df = spark.read.format("delta").load("%s/%s" % (args.gold, name))
        except Exception:
            print("[COUNT] %s absente" % name)
            continue
        total = df.count()
        dups = df.groupBy(*TABLES[name]).count().filter("count > 1").count()
        print("[COUNT] %s lignes=%d doublons=%d" % (name, total, dups))
        ok &= dups == 0
    print("[RESULT] %s" % ("OK" if ok else "ECHEC"))
    spark.stop()
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
