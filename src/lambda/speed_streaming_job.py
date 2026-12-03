"""Speed Layer (Lambda) : Kafka -> bougies 1 min -> features -> scoring MLflow -> alertes, en quasi temps réel.

Pourquoi foreachBatch : les window functions sur lignes (lag, z-score 30 min) ne sont PAS supportées en Structured
Streaming. Chaque micro-batch (10 s) est donc traité comme un DataFrame batch, avec LES MÊMES fonctions que le Batch Layer
(common.features_engine) : c'est la preuve d'anti-duplication Lambda.

Par micro-batch (trades) :
  1. append des trades dans un tampon Delta (dédoublonné sur (symbol, trade_id)) ;
  2. recalcul COMPLET des bougies des minutes touchées depuis le tampon (une minute peut être coupée entre 2 micro-batches :
     on ne somme pas des agrégats partiels, on réagrège les trades -> idempotent en cas de rejeu) ;
  3. MERGE dans gold/gold_speed_bars ;
  4. relecture des ~45 dernières minutes de bougies, densify + compute_features ;
  5. scoring avec les modèles `Production` chargés UNE SEULE FOIS au démarrage ;
  6. MERGE dans gold/gold_speed_windows (layer_source='speed') et gold/gold_realtime_alerts ;
  7. copie JDBC vers Postgres analytics_db.serving (Grafana).
Le carnet d'ordres suit un flux parallèle (gold/gold_speed_orderbook_1m) joint aux fenêtres : il enrichit Grafana et la règle
d'alerte mais n'entre PAS dans les features ML (pas d'historique de carnet pour entraîner).

Exécution (long-running) :
  docker exec -d cs-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
      --driver-memory 768m --executor-memory 1g --total-executor-cores 2 \
      /opt/spark-apps/src/lambda/speed_streaming_job.py
"""
import argparse
import os
import sys
import time
import traceback

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from delta.tables import DeltaTable  # noqa: E402
from pyspark.ml.functions import vector_to_array  # noqa: E402
from pyspark.sql import DataFrame, SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common import features_engine as fe  # noqa: E402
from lakehouse.bronze_to_silver import ORDERBOOK_JSON_SCHEMA, TRADES_JSON_SCHEMA  # noqa: E402  (contrat de M1, réutilisé)

GOLD = "s3a://lakehouse/gold"
P_TRADES_BUF = GOLD + "/speed_trades_buffer"
P_BOOK_BUF = GOLD + "/speed_orderbook_buffer"
P_BARS = GOLD + "/gold_speed_bars"
P_BOOK_1M = GOLD + "/gold_speed_orderbook_1m"
P_WINDOWS = GOLD + "/gold_speed_windows"
P_ALERTS = GOLD + "/gold_realtime_alerts"
CKPT = "s3a://lakehouse/checkpoints"
HISTORY_MIN = 45
BAR_COLS_X = fe.BAR_COLUMNS


# ----------------------------------------------------------------------------- utilitaires Delta
def upsert(spark, df, path, keys, update_cols=None):
    """MERGE (upsert) ; crée la table au premier appel."""
    if not DeltaTable.isDeltaTable(spark, path):
        df.limit(0).write.format("delta").save(path)
    cond = " AND ".join("t.%s = s.%s" % (k, k) for k in keys)
    m = DeltaTable.forPath(spark, path).alias("t").merge(df.alias("s"), cond)
    m = m.whenMatchedUpdate(set={c: "s.%s" % c for c in update_cols}) if update_cols else m.whenMatchedUpdateAll()
    m.whenNotMatchedInsertAll().execute()


def minute_of(ts_col):
    return F.timestamp_seconds(F.col(ts_col).cast("long") - (F.col(ts_col).cast("long") % 60))


def append(df, path):
    df.write.format("delta").mode("append").save(path)


def delta_exists(spark, path):
    return DeltaTable.isDeltaTable(spark, path)


# ----------------------------------------------------------------------------- parsing (contrat M1)
def parse_trades(raw):
    d = raw.select(F.from_json(F.col("value").cast("string"), TRADES_JSON_SCHEMA).alias("d")).select("d.*")
    return (
        d.filter(F.col("symbol").isin(fe.SYMBOLS) & (F.col("price") > 0) & (F.col("quantity") > 0) & F.col("trade_id").isNotNull())
        .withColumn("trade_time", F.to_timestamp(F.col("trade_time_ms") / 1000.0))
        .withColumn("quote_volume", F.col("price") * F.col("quantity"))
        .select("symbol", "trade_id", "price", "quantity", "quote_volume", "is_buyer_maker", "trade_time")
    )


def parse_book(raw):
    d = raw.select(F.from_json(F.col("value").cast("string"), ORDERBOOK_JSON_SCHEMA).alias("d")).select("d.*")
    return (
        d.filter(F.col("symbol").isin(fe.SYMBOLS) & (F.col("best_bid_price") > 0) & (F.col("best_ask_price") >= F.col("best_bid_price")))
        .withColumn("event_time", F.to_timestamp(F.col("event_time_ms") / 1000.0))
        .withColumn("mid_price", (F.col("best_bid_price") + F.col("best_ask_price")) / 2.0)
        .withColumn("spread_bps", 10000.0 * (F.col("best_ask_price") - F.col("best_bid_price")) / F.col("mid_price"))
        .withColumn("orderbook_imbalance", (F.col("best_bid_qty") - F.col("best_ask_qty")) / (F.col("best_bid_qty") + F.col("best_ask_qty") + F.lit(1e-9)))
        .select("symbol", "update_id", "event_time", "spread_bps", "orderbook_imbalance")
    )


# ----------------------------------------------------------------------------- Postgres (Grafana)
def jdbc_props():
    return {"user": os.getenv("POSTGRES_USER", ""), "password": os.getenv("POSTGRES_PASSWORD", ""), "driver": "org.postgresql.Driver"}


def jdbc_push(df, table, url):
    # overwrite + truncate : la table et ses droits sont conservés, seules les lignes sont remplacées.
    df.write.mode("overwrite").option("truncate", "true").jdbc(url, table, properties=jdbc_props())


def load_registry_model(spark, name, stage="Production"):
    """Charge le modèle `stage` du Model Registry dans un cluster multi-conteneurs.

    mlflow.spark.load_model télécharge dans un dossier LOCAL du driver, invisible de l'exécuteur (autre conteneur) :
    on copie donc l'artefact sur MinIO (s3a) puis on le charge depuis là. Chemin versionné : nom_vN.
    """
    import mlflow
    from mlflow.tracking import MlflowClient
    from pyspark.ml import PipelineModel
    mlflow.set_tracking_uri(os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000"))
    mv = MlflowClient().get_latest_versions(name, [stage])[0]
    dst = "s3a://lakehouse/tmp/models/%s_v%s" % (name, mv.version)
    jvm, conf = spark._jvm, spark._jsc.hadoopConfiguration()
    dst_path = jvm.org.apache.hadoop.fs.Path(dst)
    fs = dst_path.getFileSystem(conf)
    if not fs.exists(dst_path):
        local = mlflow.artifacts.download_artifacts(artifact_uri="models:/%s/%s" % (name, stage))
        fs.copyFromLocalFile(False, True, jvm.org.apache.hadoop.fs.Path("file:" + os.path.join(local, "sparkml")), dst_path)
    return PipelineModel.load(dst), mv.version


# ----------------------------------------------------------------------------- job
class SpeedJob(object):
    def __init__(self, spark, args):
        self.spark, self.args = spark, args
        self.batches = 0
        t = time.time()
        # Modèles chargés UNE FOIS (un rechargement par micro-batch coûterait plusieurs secondes).
        self.pump_model, v1 = load_registry_model(spark, "cryptosentinel_pump_dump")
        self.vol_model, v2 = load_registry_model(spark, "cryptosentinel_volatility")
        print("[SPEED] modèles Production : pump_dump v%s, volatility v%s" % (v1, v2), flush=True)
        print("[SPEED] modèles Production chargés en %.1fs" % (time.time() - t), flush=True)
        self.url = "jdbc:postgresql://postgres:5432/analytics_db"

    # -- carnet d'ordres : minute -> moyennes
    def process_book(self, batch_df, batch_id):
        if batch_df.rdd.isEmpty():
            return
        spark = self.spark
        batch_df.cache()
        append(batch_df, P_BOOK_BUF)
        minutes = batch_df.select("symbol", minute_of("event_time").alias("window_start")).distinct()
        lo = minutes.agg(F.min("window_start")).first()[0]
        buf = (spark.read.format("delta").load(P_BOOK_BUF).filter(F.col("event_time") >= F.lit(lo))
               .withColumn("window_start", minute_of("event_time")).join(F.broadcast(minutes), ["symbol", "window_start"])
               .dropDuplicates(["symbol", "update_id"]))
        agg = fe.orderbook_to_1m(buf)
        upsert(spark, agg, P_BOOK_1M, ["symbol", "window_start"])
        batch_df.unpersist()

    # -- trades : bougies -> features -> score -> alertes
    def process_trades(self, batch_df, batch_id):
        if batch_df.rdd.isEmpty():
            return
        t0 = time.time()
        spark, a = self.spark, self.args
        batch_df.cache()
        append(batch_df, P_TRADES_BUF)
        minutes = batch_df.select("symbol", minute_of("trade_time").alias("window_start")).distinct().cache()
        lo = minutes.agg(F.min("window_start")).first()[0]

        buf = (spark.read.format("delta").load(P_TRADES_BUF).filter(F.col("trade_time") >= F.lit(lo))
               .withColumn("window_start", minute_of("trade_time")).join(F.broadcast(minutes), ["symbol", "window_start"])
               .drop("window_start").dropDuplicates(["symbol", "trade_id"]))
        bars = fe.trades_to_bars_1m(buf).withColumn("computed_at", F.current_timestamp())
        upsert(spark, bars, P_BARS, ["symbol", "window_start"])

        hist = (spark.read.format("delta").load(P_BARS)
                .filter(F.col("window_start") >= F.lit(lo) - F.expr("INTERVAL %d MINUTES" % HISTORY_MIN)).select(*fe.BAR_COLUMNS))
        feats = fe.compute_features(fe.densify_bars_1m(hist))
        feats = feats.join(F.broadcast(minutes), ["symbol", "window_start"])          # on ne score que les minutes touchées
        if delta_exists(spark, P_BOOK_1M):
            book = spark.read.format("delta").load(P_BOOK_1M).select("symbol", "window_start", "avg_spread_bps", "avg_orderbook_imbalance")
            feats = feats.join(book, ["symbol", "window_start"], "left")
        else:
            feats = feats.withColumn("avg_spread_bps", F.lit(None).cast("double")).withColumn("avg_orderbook_imbalance", F.lit(None).cast("double"))
        for c in fe.FEATURE_COLUMNS:
            feats = feats.withColumn(c, F.col(c).cast("double"))
        feats = feats.cache()

        keys = ["symbol", "window_start"]
        pump = self.pump_model.transform(feats).select(*keys, vector_to_array("probability")[1].alias("pump_score"))
        vol = self.vol_model.transform(feats).select(*keys, F.col("prediction").alias("predicted_vol_5m"))
        scored = (feats.join(pump, keys).join(vol, keys)
                  .withColumn("layer_source", F.lit("speed")).withColumn("computed_at", F.current_timestamp()))
        scored = scored.cache()
        upsert(spark, scored, P_WINDOWS, keys)

        # Alertes : modèle OU règle métier (volume anormal + pression acheteuse), enrichie du carnet.
        rule = (F.col("volume_zscore_30m") > 3) & (F.col("buy_pressure_ratio") > 0.7)
        model_hit = F.col("pump_score") >= a.alert_threshold
        red = (F.col("pump_score") >= a.red_threshold) | (rule & (F.col("return_5m") > 0.03))
        alerts = (
            scored.filter(model_hit | rule)
            .withColumn("risk_level", F.when(red, "Rouge").otherwise("Orange"))
            .withColumn("reason", F.concat_ws(" | ",
                F.when(model_hit, F.format_string("modèle pump_score=%.2f", F.col("pump_score"))),
                F.when(rule, F.format_string("règle z-volume=%.1f achat=%.0f%%", F.col("volume_zscore_30m"), F.col("buy_pressure_ratio") * 100)),
                F.when(F.col("avg_orderbook_imbalance") > 0.5, F.format_string("carnet acheteur=%.2f", F.col("avg_orderbook_imbalance")))))
            .withColumn("alert_id", F.substring(F.sha2(F.concat_ws("|", F.col("symbol"), F.col("window_start").cast("long")), 256), 1, 16))
            .withColumn("created_at", F.current_timestamp()).withColumn("updated_at", F.current_timestamp())
            .select("alert_id", "symbol", "window_start", "pump_score", "predicted_vol_5m", "risk_level", "reason", "created_at", "updated_at")
        )
        n_alerts = alerts.count()
        if n_alerts:
            # created_at n'est jamais écrasé : un même (symbole, minute) peut s'aggraver d'un micro-batch à l'autre.
            upsert(spark, alerts, P_ALERTS, ["alert_id"], update_cols=["pump_score", "predicted_vol_5m", "risk_level", "reason", "updated_at"])

        if not a.no_jdbc:
            try:
                recent = (spark.read.format("delta").load(P_WINDOWS)
                          .filter(F.col("window_start") >= F.current_timestamp() - F.expr("INTERVAL 120 MINUTES"))
                          .select("symbol", "window_start", "close", "volume", "vwap", "return_1m", "return_5m", "volume_zscore_30m",
                                  "buy_pressure_ratio", "realized_vol_15m", "avg_spread_bps", "avg_orderbook_imbalance",
                                  "pump_score", "predicted_vol_5m", "category", "market_session"))
                jdbc_push(recent, "serving.latest_windows", self.url)
                if n_alerts or self.batches == 0:
                    jdbc_push(spark.read.format("delta").load(P_ALERTS).filter(F.col("window_start") >= F.current_timestamp() - F.expr("INTERVAL 24 HOURS")),
                              "serving.realtime_alerts", self.url)
            except Exception:
                print("[SPEED][WARN] copie JDBC échouée (le flux continue) :\n" + traceback.format_exc(limit=2), flush=True)

        self.batches += 1
        if self.batches % 30 == 0:   # rétention du tampon : 3 h
            for p, col in ((P_TRADES_BUF, "trade_time"), (P_BOOK_BUF, "event_time")):
                DeltaTable.forPath(spark, p).delete("%s < current_timestamp() - INTERVAL 3 HOURS" % col)
        print("[SPEED] batch %s : %d trades, %d fenêtres, %d alertes, %.1fs" % (
            batch_id, batch_df.count(), scored.count(), n_alerts, time.time() - t0), flush=True)
        scored.unpersist(); feats.unpersist(); minutes.unpersist(); batch_df.unpersist()


def kafka_stream(spark, topic, args):
    start_ms = int((time.time() - args.warmup_minutes * 60) * 1000)
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
            .option("subscribe", topic).option("startingTimestamp", str(start_ms))   # ignoré si un checkpoint existe
            .option("maxOffsetsPerTrigger", args.max_offsets).option("failOnDataLoss", "false").load())


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--warmup-minutes", type=int, default=60, help="historique Kafka relu au 1er démarrage (réchauffe les fenêtres)")
    ap.add_argument("--trigger-seconds", type=int, default=10)
    ap.add_argument("--max-offsets", type=int, default=40000)
    ap.add_argument("--alert-threshold", type=float, default=0.5)
    ap.add_argument("--red-threshold", type=float, default=0.7)
    ap.add_argument("--no-jdbc", action="store_true")
    ap.add_argument("--checkpoint-suffix", default="")
    ap.add_argument("--run-seconds", type=int, default=0, help="0 = tourne jusqu'à l'arrêt ; sinon s'arrête après N secondes")
    args = ap.parse_args()

    spark = (SparkSession.builder.appName("CryptoSentinel-Speed-Layer")
             .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "2")
             .config("spark.databricks.delta.schema.autoMerge.enabled", "true").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    job = SpeedJob(spark, args)

    trig = "%d seconds" % args.trigger_seconds
    trades = (kafka_stream(spark, "binance.trades.raw", args).transform(parse_trades)
              .withWatermark("trade_time", "30 seconds").dropDuplicates(["symbol", "trade_id", "trade_time"]))
    q1 = (trades.writeStream.foreachBatch(job.process_trades).trigger(processingTime=trig)
          .option("checkpointLocation", "%s/speed_trades%s" % (CKPT, args.checkpoint_suffix)).start())
    book = kafka_stream(spark, "binance.orderbook.raw", args).transform(parse_book)
    q2 = (book.writeStream.foreachBatch(job.process_book).trigger(processingTime=trig)
          .option("checkpointLocation", "%s/speed_orderbook%s" % (CKPT, args.checkpoint_suffix)).start())
    print("[SPEED] flux démarrés (trigger %s, watermark 30s)" % trig, flush=True)
    if args.run_seconds:
        q1.awaitTermination(args.run_seconds)
        q1.stop(); q2.stop()
    else:
        spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
