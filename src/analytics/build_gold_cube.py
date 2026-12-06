"""Cube analytique Gold : schéma en étoile (dimensions + table de faits) pour l'OLAP et Superset.

  gold_dim_asset        (asset_key, symbol, base_asset, category, tier)
  gold_dim_time         (time_key = yyyyMMddHH, full_date, hour, day_of_week, day_name, market_session)   grain = heure
  gold_dim_risk_level   (risk_key, risk_label)  1 Normal | 2 Volatilité élevée | 3 Suspicion Pump & Dump
  gold_fact_market_windows (asset_key, time_key, risk_key, window_start, volume_usdt, vwap, realized_vol, predicted_vol,
                            pump_score, is_alert, ...)   grain = 1 fenêtre d'une minute par actif

Alimentée depuis gold_market_unified (batch + speed). Le batch n'a pas de prédictions : on SCORE l'historique avec les modèles
Production (chargés une fois). Attention : ces scores sont « dans l'échantillon » avant la date de coupure d'entraînement ;
`scored_out_of_sample` marque les fenêtres postérieures à la coupure (les seules à citer comme performance).

Exécution :
  docker exec cs-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
      --driver-memory 768m --executor-memory 1g --total-executor-cores 2 /opt/spark-apps/src/analytics/build_gold_cube.py
"""
import argparse
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from pyspark.ml.functions import vector_to_array  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common import config as cfg  # noqa: E402
from common import features_engine as fe  # noqa: E402
from ml.registry_loader import load_registry_model  # noqa: E402

GOLD = cfg.GOLD
ALERT_THRESHOLD = 0.5
RISK = [(1, "Normal"), (2, "Volatilité élevée"), (3, "Suspicion Pump & Dump")]
TIER = {"Large Cap": "Tier 1 - Large Cap", "Altcoin": "Tier 2 - Altcoin", "Memecoin": "Tier 3 - Memecoin (risque élevé)"}
DAYS = {1: "Dimanche", 2: "Lundi", 3: "Mardi", 4: "Mercredi", 5: "Jeudi", 6: "Vendredi", 7: "Samedi"}


def build_dims(spark, hours_df):
    """Construit les dimensions actif, temps (grain heure) et niveau de risque."""
    assets = spark.createDataFrame(
        [(i + 1, s, s.replace("USDT", ""), fe.SYMBOL_CATEGORY[s], TIER[fe.SYMBOL_CATEGORY[s]]) for i, s in enumerate(fe.SYMBOLS)],
        ["asset_key", "symbol", "base_asset", "category", "tier"])
    risk = spark.createDataFrame(RISK, ["risk_key", "risk_label"])
    hour_ts = F.col("hour_ts")
    sess = None
    for name, start, end in fe.MARKET_SESSIONS:
        cond = (F.hour(hour_ts) >= start) & (F.hour(hour_ts) < end)
        sess = F.when(cond, F.lit(name)) if sess is None else sess.when(cond, F.lit(name))
    day_map = F.create_map(*[x for kv in DAYS.items() for x in (F.lit(kv[0]), F.lit(kv[1]))])
    time_dim = (hours_df.select("hour_ts").distinct()
                .withColumn("time_key", F.date_format(hour_ts, "yyyyMMddHH").cast("int"))
                .withColumn("full_date", F.to_date(hour_ts)).withColumn("hour", F.hour(hour_ts))
                .withColumn("day_of_week", F.dayofweek(hour_ts)).withColumn("day_name", day_map[F.dayofweek(hour_ts)])
                .withColumn("market_session", sess.otherwise("Off-hours"))
                .select("time_key", "full_date", "hour", "day_of_week", "day_name", "market_session"))
    return assets, time_dim, risk


def oos_cutoff(spark, cli_value):
    """Date de coupure train/test : valeur CLI, sinon première fenêtre réelle du split `test` (calculée par prepare_training_data)."""
    if cli_value:
        return cli_value
    row = (spark.read.format("delta").load(GOLD + "/ml_training_set").filter("split = 'test' and not is_synthetic")
           .agg(F.min("window_start")).first())
    return str(row[0]) if row and row[0] else None


def main():
    ap = argparse.ArgumentParser(description="Construit l'étoile Gold (dimensions + faits) et score l'historique avec les modèles Production.")
    ap.add_argument("--source", default=GOLD + "/gold_market_unified")
    ap.add_argument("--oos-from", help="date de coupure train/test (défaut : première fenêtre réelle du split test de ml_training_set)")
    ap.add_argument("--vol-quantile", type=float, default=0.95, help="seuil par actif de la « Volatilité élevée »")
    args = ap.parse_args()
    t0 = time.time()
    spark = (SparkSession.builder.appName("CryptoSentinel-Gold-Cube").config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.hadoop.fs.defaultFS", cfg.LAKEHOUSE)
             .config("spark.hadoop.fs.s3.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    src = spark.read.format("delta").load(args.source)
    feats = src
    for c in fe.FEATURE_COLUMNS:
        feats = feats.withColumn(c, F.col(c).cast("double"))

    # --- scoring de l'historique (les lignes speed gardent leur score temps réel)
    pump_model, v1 = load_registry_model(spark, "cryptosentinel_pump_dump")
    vol_model, v2 = load_registry_model(spark, "cryptosentinel_volatility")
    print("[CUBE] modèles Production : pump_dump v%s, volatility v%s" % (v1, v2))
    keys = ["symbol", "window_start"]
    base = feats.select(*keys, *fe.FEATURE_COLUMNS)
    pump = pump_model.transform(base).select(*keys, vector_to_array("probability")[1].alias("_pump"))
    vol = vol_model.transform(base).select(*keys, F.col("prediction").alias("_vol"))
    scored = (feats.join(pump, keys).join(vol, keys)
              .withColumn("pump_score", F.coalesce(F.col("pump_score"), F.col("_pump")))
              .withColumn("predicted_vol_5m", F.coalesce(F.col("predicted_vol_5m"), F.col("_vol"))).drop("_pump", "_vol"))

    oos_from = oos_cutoff(spark, args.oos_from)
    print("[CUBE] coupure hors échantillon : %s" % oos_from)

    # --- dimensions
    scored = scored.withColumn("hour_ts", F.date_trunc("hour", F.col("window_start")))
    assets, time_dim, risk = build_dims(spark, scored)

    # --- faits
    rule = (F.col("volume_zscore_30m") > 3) & (F.col("buy_pressure_ratio") > 0.7)
    q = scored.groupBy("symbol").agg(F.expr("percentile_approx(realized_vol_15m, %f)" % args.vol_quantile).alias("_vol_hi"))
    fact = (
        scored.join(F.broadcast(q), "symbol").join(F.broadcast(assets.select("asset_key", "symbol")), "symbol")
        .withColumn("time_key", F.date_format("hour_ts", "yyyyMMddHH").cast("int"))
        .withColumn("is_alert", (F.col("pump_score") >= ALERT_THRESHOLD) | rule)
        .withColumn("risk_key", F.when(F.col("is_alert"), 3).when(F.col("realized_vol_15m") > F.col("_vol_hi"), 2).otherwise(1))
        .withColumn("scored_out_of_sample", (F.col("window_start") >= F.lit(oos_from).cast("timestamp")) if oos_from else F.lit(False))
        .select("asset_key", "time_key", "risk_key", "window_start",
                F.col("quote_asset_volume").alias("volume_usdt"), "vwap", "close", "return_5m",
                F.col("realized_vol_15m").alias("realized_vol"), F.col("predicted_vol_5m").alias("predicted_vol"),
                "pump_score", "volume_zscore_30m", "buy_pressure_ratio", "is_alert", "scored_out_of_sample", "layer_source")
    )

    for name, df in (("gold_dim_asset", assets), ("gold_dim_time", time_dim), ("gold_dim_risk_level", risk)):
        df.coalesce(1).write.format("delta").mode("overwrite").option("overwriteSchema", "true").save("%s/%s" % (GOLD, name))
    (fact.write.format("delta").mode("overwrite").option("overwriteSchema", "true").partitionBy("asset_key")
     .save(GOLD + "/gold_fact_market_windows"))

    f = spark.read.format("delta").load(GOLD + "/gold_fact_market_windows")
    # un seul passage sur la table de faits : lignes, alertes et fenêtres hors échantillon par niveau de risque
    rows = (f.groupBy("risk_key").agg(F.count("*").alias("n"), F.sum(F.col("is_alert").cast("int")).alias("alertes"),
                                      F.sum(F.col("scored_out_of_sample").cast("int")).alias("oos")).orderBy("risk_key").collect())
    print("\n[CUBE] gold_fact_market_windows : %d lignes" % sum(r["n"] for r in rows))
    for r in rows:
        print("[CUBE]   risk_key=%d : %d lignes" % (r["risk_key"], r["n"]))
    print("[CUBE] alertes : %d | hors échantillon : %d fenêtres" % (sum(r["alertes"] for r in rows), sum(r["oos"] for r in rows)))
    print("[TIME] %.1f s" % (time.time() - t0))
    spark.stop()


if __name__ == "__main__":
    main()
