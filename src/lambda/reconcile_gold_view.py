"""Réconciliation Lambda : vue unifiée gold_market_unified = batch (passé consolidé) + speed (présent).

Règle : batch où window_start < watermark  U  speed où window_start >= watermark, dédoublonné sur (symbol, window_start)
avec PRIORITÉ AU BATCH (couche « vérité » recalculée sur le master dataset ; le speed est une approximation fraîche).
Le watermark est celui du DERNIER run batch (gold/_batch_watermark) : ce n'est pas un 'T-1h' fixe, il avance avec le batch.

Sortie :
  <gold>/gold_market_unified  (Delta, écrasée à chaque run : c'est une vue matérialisée)
  vue Spark SQL TEMPORAIRE `gold_market_unified` (session) ; la table Delta reste la référence persistante.
  (Pas de metastore Hive dans la stack : une vue persistante n'aurait pas de catalogue où vivre. Superset lit Postgres.)

Exécution :
  docker exec cs-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
      --driver-memory 768m --executor-memory 1g --total-executor-cores 2 /opt/spark-apps/src/lambda/reconcile_gold_view.py
"""
import argparse
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from pyspark.sql import SparkSession, Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common import config as cfg  # noqa: E402
from common import features_engine as fe  # noqa: E402

UNIFIED_COLS = (
    ["symbol", "window_start", "window_end", "open", "high", "low", "close", "volume", "quote_asset_volume", "number_of_trades",
     "taker_buy_base_vol", "taker_buy_quote_vol", "vwap"]
    + list(fe.FEATURE_COLUMNS) + ["category", "market_session"]
)


def build_unified(spark, gold):
    """Retourne (DataFrame unifié, watermark de coupure) à partir des tables batch, speed et du dernier watermark."""
    wm = spark.read.format("delta").load(gold + "/_batch_watermark").orderBy(F.col("computed_at").desc()).limit(1).first()
    watermark = wm["watermark_ts"]
    batch = (spark.read.format("delta").load(gold + "/gold_market_windows").filter(F.col("window_start") < F.lit(watermark))
             .select(*UNIFIED_COLS, F.col("bar_source"), F.lit(None).cast("double").alias("pump_score"),
                     F.lit(None).cast("double").alias("predicted_vol_5m"),
                     F.lit(None).cast("double").alias("avg_spread_bps"), F.lit(None).cast("double").alias("avg_orderbook_imbalance"),
                     F.lit("batch").alias("layer_source"), F.lit(0).alias("_prio")))
    speed = (spark.read.format("delta").load(gold + "/gold_speed_windows").filter(F.col("window_start") >= F.lit(watermark))
             .select(*UNIFIED_COLS, F.lit("live_trades").alias("bar_source"), "pump_score", "predicted_vol_5m",
                     "avg_spread_bps", "avg_orderbook_imbalance", F.lit("speed").alias("layer_source"), F.lit(1).alias("_prio")))
    w = Window.partitionBy("symbol", "window_start").orderBy("_prio")
    unified = batch.unionByName(speed).withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn", "_prio")
    return unified, watermark


def main():
    ap = argparse.ArgumentParser(description="Construit gold_market_unified (batch avant le watermark, speed après, sans doublon).")
    ap.add_argument("--gold", default=cfg.GOLD, help="racine Delta de la couche Gold (défaut : variable GOLD_PATH ou s3a://lakehouse/gold)")
    args = ap.parse_args()

    t0 = time.time()
    spark = SparkSession.builder.appName("CryptoSentinel-Reconcile").config("spark.sql.session.timeZone", "UTC").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    target = args.gold + "/gold_market_unified"
    unified, watermark = build_unified(spark, args.gold)
    unified.write.format("delta").mode("overwrite").option("overwriteSchema", "true").partitionBy("symbol").save(target)
    spark.sql("CREATE OR REPLACE TEMPORARY VIEW gold_market_unified AS SELECT * FROM delta.`%s`" % target)
    print("[OK] gold_market_unified écrite ; watermark de coupure = %s" % watermark)
    spark.sql("SELECT layer_source, count(*) AS lignes, min(window_start) AS debut, max(window_start) AS fin "
              "FROM gold_market_unified GROUP BY layer_source ORDER BY layer_source").show(truncate=False)
    print("[TIME] %.1f s" % (time.time() - t0))
    spark.stop()


if __name__ == "__main__":
    main()
