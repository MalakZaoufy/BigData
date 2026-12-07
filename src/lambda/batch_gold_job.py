"""Batch Layer (Lambda) : recalcule le MASTER DATASET complet -> gold/gold_market_windows.

Master dataset = klines historiques officielles (Binance Vision)  U  trades live (Silver) agrégés en bougies.
En cas de chevauchement sur (symbol, window_start), la kline officielle est prioritaire.
Les features sont calculées par common.features_engine.compute_features : exactement la même fonction que le Speed Layer.

Sorties :
  s3a://lakehouse/gold/gold_market_windows  (Delta, MERGE sur (symbol, window_start), layer_source='batch')
  s3a://lakehouse/gold/_batch_watermark     (Delta, 1 ligne par run : watermark_ts = max(window_start) traité)

Le job est idempotent : le relancer sur les mêmes entrées ne crée aucun doublon (MERGE).
Le watermark sert de coupure de réconciliation (reconcile_gold_view.py) : ce n'est PAS un 'T-1h' fixe.

Exécution (dans le conteneur) :
  docker exec cs-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
      --driver-memory 512m --executor-memory 1g --total-executor-cores 2 \
      /opt/spark-apps/src/lambda/batch_gold_job.py
"""
import argparse
import os
import sys
import time
import uuid

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from delta.tables import DeltaTable  # noqa: E402
from pyspark.sql import DataFrame, SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common import features_engine as fe  # noqa: E402
from common import config as cfg  # noqa: E402

SILVER_KLINES = cfg.SILVER + "/historical_klines_1m"
SILVER_TRADES = cfg.SILVER + "/trades"
GOLD_WINDOWS = cfg.GOLD + "/gold_market_windows"
GOLD_WATERMARK = cfg.GOLD + "/_batch_watermark"
MERGE_KEY = "t.symbol = s.symbol AND t.window_start = s.window_start"


def build_master_bars(spark: SparkSession, klines_path: str, trades_path: str) -> DataFrame:
    """Klines officielles U bougies issues des trades live (minutes complètes uniquement)."""
    klines = (
        spark.read.format("delta").load(klines_path)
        .select(*fe.BAR_COLUMNS)
        .withColumn("bar_source", F.lit("binance_klines"))
    )

    trades = spark.read.format("delta").load(trades_path)
    # La dernière minute de données peut être incomplète : on ne la traite qu'au run suivant.
    horizon = trades.agg(F.max(F.col("trade_time").cast("long")).alias("mx")).withColumn(
        "horizon_minute", F.timestamp_seconds(F.col("mx") - (F.col("mx") % 60))
    ).select("horizon_minute")

    live = fe.densify_bars_1m(fe.trades_to_bars_1m(trades))
    live = (
        live.crossJoin(F.broadcast(horizon))
        .filter(F.col("window_start") < F.col("horizon_minute"))
        .drop("horizon_minute")
    )
    # Priorité aux klines officielles en cas de chevauchement.
    live_only = (
        live.join(klines.select("symbol", "window_start"), ["symbol", "window_start"], "left_anti")
        .withColumn("bar_source", F.lit("live_trades"))
    )
    return klines.unionByName(live_only.select(*klines.columns)).dropDuplicates(["symbol", "window_start"])


def merge_into_gold(spark: SparkSession, df: DataFrame, path: str) -> None:
    """Upsert idempotent (MERGE sur symbol, window_start) ; crée la table au premier appel."""
    if DeltaTable.isDeltaTable(spark, path):
        (
            DeltaTable.forPath(spark, path).alias("t")
            .merge(df.alias("s"), MERGE_KEY)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        df.write.format("delta").partitionBy("symbol").save(path)


def main() -> None:
    parser = argparse.ArgumentParser(description="Batch Layer : master dataset -> gold_market_windows (MERGE)")
    parser.add_argument("--klines", default=SILVER_KLINES)
    parser.add_argument("--trades", default=SILVER_TRADES)
    parser.add_argument("--gold", default=GOLD_WINDOWS)
    parser.add_argument("--watermark", default=GOLD_WATERMARK)
    args = parser.parse_args()

    t0 = time.time()
    spark = (
        SparkSession.builder.appName("CryptoSentinel-Batch-Gold")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    bars = build_master_bars(spark, args.klines, args.trades)
    features = (
        fe.compute_features(bars)
        .withColumn("layer_source", F.lit("batch"))
        .withColumn("computed_at", F.current_timestamp())
    )
    features = features.cache()
    total = features.count()

    merge_into_gold(spark, features, args.gold)

    # Watermark = dernière fenêtre complète traitée. Une ligne par run (historique d'audit).
    stats = features.agg(
        F.max("window_start").alias("watermark_ts"),
        F.sum(F.when(F.col("bar_source") == "binance_klines", 1).otherwise(0)).alias("rows_klines"),
        F.sum(F.when(F.col("bar_source") == "live_trades", 1).otherwise(0)).alias("rows_live"),
    ).withColumn("run_id", F.lit(str(uuid.uuid4()))).withColumn("rows_total", F.lit(total)).withColumn(
        "computed_at", F.current_timestamp()
    ).select("run_id", "computed_at", "watermark_ts", "rows_total", "rows_klines", "rows_live")
    stats.write.format("delta").mode("append").save(args.watermark)

    print("[OK] gold_market_windows mis à jour par MERGE (idempotent).")
    stats.show(truncate=False)
    gold = spark.read.format("delta").load(args.gold)
    print("[INFO] Lignes par symbole et par source dans Gold :")
    gold.groupBy("symbol", "bar_source").count().orderBy("symbol", "bar_source").show(30, truncate=False)
    dups = gold.groupBy("symbol", "window_start").count().filter("count > 1").count()
    print("[CHECK] doublons sur (symbol, window_start) : %d" % dups)
    print("[TIME] %.1f s" % (time.time() - t0))
    features.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
