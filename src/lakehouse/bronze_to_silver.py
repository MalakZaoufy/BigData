from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, LongType, BooleanType
)

VALID_SYMBOLS = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "DOGEUSDT", "PEPEUSDT", "SHIBUSDT"]

TRADES_JSON_SCHEMA = StructType([
    StructField("event_type", StringType(), True),
    StructField("symbol", StringType(), True),
    StructField("trade_id", LongType(), True),
    StructField("price", DoubleType(), True),
    StructField("quantity", DoubleType(), True),
    StructField("is_buyer_maker", BooleanType(), True),
    StructField("event_time_ms", LongType(), True),
    StructField("trade_time_ms", LongType(), True),
    StructField("ingestion_ts", StringType(), True),
    StructField("source_system", StringType(), True),
])

ORDERBOOK_JSON_SCHEMA = StructType([
    StructField("event_type", StringType(), True),
    StructField("symbol", StringType(), True),
    StructField("update_id", LongType(), True),
    StructField("best_bid_price", DoubleType(), True),
    StructField("best_bid_qty", DoubleType(), True),
    StructField("best_ask_price", DoubleType(), True),
    StructField("best_ask_qty", DoubleType(), True),
    StructField("event_time_ms", LongType(), True),
    StructField("ingestion_ts", StringType(), True),
    StructField("source_system", StringType(), True),
])


def process_trades(spark: SparkSession):
    df_raw = (
        spark.read.format("delta").load("s3a://lakehouse/bronze/trades")
        .select(
            F.from_json(F.col("raw_value"), TRADES_JSON_SCHEMA).alias("d"),
            F.col("ingestion_timestamp"),
        )
        .select("d.*", "ingestion_timestamp")
    )

    # Annoter chaque anomalie détectée (aligné sur les règles Great Expectations)
    df_checked = df_raw.withColumn(
        "rejection_reason",
        F.when(F.col("symbol").isNull() | ~F.col("symbol").isin(VALID_SYMBOLS), F.lit("invalid_symbol"))
        .when(F.col("trade_id").isNull(), F.lit("null_trade_id"))
        .when(F.col("price").isNull() | (F.col("price") <= 0), F.lit("price_non_positive"))
        .when(F.col("quantity").isNull() | (F.col("quantity") <= 0), F.lit("quantity_non_positive"))
        .otherwise(F.lit(None)),
    )

    df_bad = df_checked.filter(F.col("rejection_reason").isNotNull()).withColumn(
        "quarantined_at", F.current_timestamp()
    )
    df_good = (
        df_checked.filter(F.col("rejection_reason").isNull())
        .drop("rejection_reason")
        .withColumn("trade_time", F.to_timestamp(F.col("trade_time_ms") / 1000.0))
        .withColumn("quote_volume", F.col("price") * F.col("quantity"))
        .dropDuplicates(["symbol", "trade_id"])
    )

    df_good.write.format("delta").mode("overwrite").option("overwriteSchema", "true").partitionBy("symbol").save(
        "s3a://lakehouse/silver/trades"
    )
    df_bad.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
        "s3a://lakehouse/quarantine/trades_rejected"
    )
    print(f"  [TRADES] Valides -> Silver: {df_good.count():,} | Rejetés -> Quarantine: {df_bad.count():,}")


def process_orderbook(spark: SparkSession):
    df_raw = (
        spark.read.format("delta").load("s3a://lakehouse/bronze/orderbook")
        .select(
            F.from_json(F.col("raw_value"), ORDERBOOK_JSON_SCHEMA).alias("d"),
            F.col("ingestion_timestamp"),
        )
        .select("d.*", "ingestion_timestamp")
    )

    df_checked = df_raw.withColumn(
        "rejection_reason",
        F.when(F.col("symbol").isNull() | ~F.col("symbol").isin(VALID_SYMBOLS), F.lit("invalid_symbol"))
        .when(
            F.col("best_bid_price").isNull() | (F.col("best_bid_price") <= 0)
            | F.col("best_ask_price").isNull() | (F.col("best_ask_price") <= 0),
            F.lit("price_non_positive"),
        )
        .when(F.col("best_ask_price") < F.col("best_bid_price"), F.lit("spread_negatif_ask_lt_bid"))
        .otherwise(F.lit(None)),
    )

    df_bad = df_checked.filter(F.col("rejection_reason").isNotNull()).withColumn(
        "quarantined_at", F.current_timestamp()
    )
    df_good = (
        df_checked.filter(F.col("rejection_reason").isNull())
        .drop("rejection_reason")
        .withColumn("event_time", F.to_timestamp(F.col("event_time_ms") / 1000.0))
        .withColumn("mid_price", (F.col("best_bid_price") + F.col("best_ask_price")) / 2.0)
        .withColumn(
            "spread_bps",
            10000.0 * (F.col("best_ask_price") - F.col("best_bid_price")) / F.col("mid_price"),
        )
        .withColumn(
            "orderbook_imbalance",
            (F.col("best_bid_qty") - F.col("best_ask_qty"))
            / (F.col("best_bid_qty") + F.col("best_ask_qty") + F.lit(1e-9)),
        )
        .dropDuplicates(["symbol", "update_id"])
    )

    df_good.write.format("delta").mode("overwrite").option("overwriteSchema", "true").partitionBy("symbol").save(
        "s3a://lakehouse/silver/orderbook"
    )
    df_bad.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
        "s3a://lakehouse/quarantine/orderbook_rejected"
    )
    print(f"  [ORDERBOOK] Valides -> Silver: {df_good.count():,} | Rejetés -> Quarantine: {df_bad.count():,}")


def process_historical_klines(spark: SparkSession):
    df_raw = spark.read.format("delta").load("s3a://lakehouse/bronze/historical_klines")

    open_ts_num = F.col("open_time").cast("long")
    close_ts_num = F.col("close_time").cast("long")

    df_silver = (
        df_raw.select(
            F.col("symbol"),
            # Gère automatiquement ms (13 chiffres) et µs (16 chiffres Binance 2025+)
            F.when(open_ts_num > F.lit(10**14), F.to_timestamp(open_ts_num / F.lit(1_000_000.0)))
            .otherwise(F.to_timestamp(open_ts_num / F.lit(1_000.0)))
            .alias("window_start"),
            F.when(close_ts_num > F.lit(10**14), F.to_timestamp(close_ts_num / F.lit(1_000_000.0)))
            .otherwise(F.to_timestamp(close_ts_num / F.lit(1_000.0)))
            .alias("window_end"),
            F.col("open").cast("double").alias("open"),
            F.col("high").cast("double").alias("high"),
            F.col("low").cast("double").alias("low"),
            F.col("close").cast("double").alias("close"),
            F.col("volume").cast("double").alias("volume"),
            F.col("quote_asset_volume").cast("double").alias("quote_asset_volume"),
            F.col("number_of_trades").cast("long").alias("number_of_trades"),
            F.col("taker_buy_base_vol").cast("double").alias("taker_buy_base_vol"),
            F.col("taker_buy_quote_vol").cast("double").alias("taker_buy_quote_vol"),
            F.col("ingestion_timestamp"),
            F.col("source_system"),
        )
        .filter(
            F.col("symbol").isin(VALID_SYMBOLS)
            & (F.col("open") > 0)
            & (F.col("close") > 0)
            & (F.col("high") >= F.col("low"))
            & (F.col("volume") >= 0)
        )
        .dropDuplicates(["symbol", "window_start"])
    )

    (
        df_silver.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("symbol")
        .save("s3a://lakehouse/silver/historical_klines_1m")
    )
    print(f"  [KLINES 1M] Valides -> Silver: {df_silver.count():,} lignes propres")


def main():
    spark = SparkSession.builder.appName("CryptoSentinel-Bronze-To-Silver").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    print("\n========== TRANSFORMATION BRONZE -> SILVER (+ QUARANTAINE) ==========")
    process_trades(spark)
    process_orderbook(spark)
    process_historical_klines(spark)
    print("=====================================================================\n")
    spark.stop()


if __name__ == "__main__":
    main()