import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

RAW_DIR = os.getenv("BINANCE_VISION_DIR", "/opt/spark-apps/data/raw/binance_vision")
BRONZE_PATH = "s3a://lakehouse/bronze/historical_klines"

# Schéma brut Binance Vision Klines (12 colonnes sans en-tête -> stockées en String en Bronze pour 0 perte)
KLINES_RAW_SCHEMA = StructType([
    StructField("open_time", StringType(), True),
    StructField("open", StringType(), True),
    StructField("high", StringType(), True),
    StructField("low", StringType(), True),
    StructField("close", StringType(), True),
    StructField("volume", StringType(), True),
    StructField("close_time", StringType(), True),
    StructField("quote_asset_volume", StringType(), True),
    StructField("number_of_trades", StringType(), True),
    StructField("taker_buy_base_vol", StringType(), True),
    StructField("taker_buy_quote_vol", StringType(), True),
    StructField("ignore_col", StringType(), True),
])


def main():
    spark = (
        SparkSession.builder
        .appName("CryptoSentinel-Bronze-Batch-Loader")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    print(f"[INFO] Lecture des archives CSV depuis {RAW_DIR}/*/*.csv ...")
    df_raw = (
        spark.read
        .option("header", "false")
        .schema(KLINES_RAW_SCHEMA)
        .csv(f"{RAW_DIR}/*/*.csv")
        .withColumn("source_file", F.input_file_name())
        .withColumn("symbol", F.regexp_extract(F.col("source_file"), r"/([A-Z0-9]+)-1m-", 1))
        .withColumn("ingestion_timestamp", F.current_timestamp())
        .withColumn("source_system", F.lit("binance_vision"))
        .drop("ignore_col")
    )

    total_rows = df_raw.count()
    print(f"[INFO] {total_rows:,} lignes historiques lues. Écriture Delta Lake -> {BRONZE_PATH} ...")

    (
        df_raw.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("symbol")
        .save(BRONZE_PATH)
    )

    print("[OK] Couche Bronze Batch (historical_klines) écrite avec succès !")
    spark.read.format("delta").load(BRONZE_PATH).groupBy("symbol").count().orderBy("symbol").show()
    spark.stop()


if __name__ == "__main__":
    main()