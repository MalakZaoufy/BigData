import argparse
import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")

STREAMS_CONFIG = [
    {
        "name": "trades",
        "topic": "binance.trades.raw",
        "source_system": "kafka_binance_trades",
        "delta_path": "s3a://lakehouse/bronze/trades",
        "checkpoint": "s3a://lakehouse/checkpoints/bronze_trades",
    },
    {
        "name": "orderbook",
        "topic": "binance.orderbook.raw",
        "source_system": "kafka_binance_orderbook",
        "delta_path": "s3a://lakehouse/bronze/orderbook",
        "checkpoint": "s3a://lakehouse/checkpoints/bronze_orderbook",
    },
    {
        "name": "cdc_traders",
        "topic": "pg_compliance.public.traders_simules",
        "source_system": "debezium_pg",
        "delta_path": "s3a://lakehouse/bronze/cdc_traders",
        "checkpoint": "s3a://lakehouse/checkpoints/bronze_cdc_traders",
    },
]


def start_bronze_stream(spark: SparkSession, cfg: dict, continuous: bool):
    df_kafka = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", cfg["topic"])
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    # Archivage Bronze pur : clé + payload JSON brut + métadonnées Kafka + horodatage d'ingestion
    df_bronze = df_kafka.select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("raw_value"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.current_timestamp().alias("ingestion_timestamp"),
        F.lit(cfg["source_system"]).alias("source_system"),
    )

    writer = (
        df_bronze.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", cfg["checkpoint"])
    )

    if continuous:
        query = writer.trigger(processingTime="10 seconds").start(cfg["delta_path"])
    else:
        # Mode micro-batch borné : vide tous les messages disponibles puis s'arrête proprement
        query = writer.trigger(availableNow=True).start(cfg["delta_path"])

    print(f"[STREAM] {cfg['name']} : topic '{cfg['topic']}' -> {cfg['delta_path']}")
    return query


def main():
    parser = argparse.ArgumentParser(description="Spark Structured Streaming #1 : Kafka -> Bronze Delta")
    parser.add_argument(
        "--continuous",
        action="store_true",
        help="Tourne en continu (micro-batch 10s). Par défaut : mode availableNow=True (traite tout puis quitte).",
    )
    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("CryptoSentinel-Bronze-Stream-Writer")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    mode_label = "CONTINU (10s)" if args.continuous else "AVAILABLE_NOW (drain + exit)"
    print(f"[INFO] Démarrage de Bronze Stream Writer en mode {mode_label}...")

    queries = [start_bronze_stream(spark, cfg, args.continuous) for cfg in STREAMS_CONFIG]

    if args.continuous:
        spark.streams.awaitAnyTermination()
    else:
        for q in queries:
            q.awaitTermination()
        print("[OK] Tous les flux Kafka ont été archivés en Delta Lake Bronze avec checkpoints !")

    spark.stop()


if __name__ == "__main__":
    main()