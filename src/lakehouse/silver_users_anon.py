import os
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, LongType

RGPD_SALT = os.getenv("RGPD_SALT", "change_me_super_secret_salt_2026")
BRONZE_CDC_PATH = "s3a://lakehouse/bronze/cdc_traders"
SILVER_USERS_PATH = "s3a://lakehouse/silver/users_anon"

TRADER_RECORD_SCHEMA = StructType([
    StructField("trader_id", IntegerType(), True),
    StructField("username", StringType(), True),
    StructField("full_name", StringType(), True),
    StructField("email", StringType(), True),
    StructField("ip_address", StringType(), True),
    StructField("wallet_address", StringType(), True),
    StructField("country", StringType(), True),
    StructField("risk_flag", StringType(), True),
    StructField("updated_at", LongType(), True),
])

DEBEZIUM_ENVELOPE_SCHEMA = StructType([
    StructField(
        "payload",
        StructType([
            StructField("before", TRADER_RECORD_SCHEMA, True),
            StructField("after", TRADER_RECORD_SCHEMA, True),
            StructField("op", StringType(), True),
            StructField("ts_ms", LongType(), True),
        ]),
        True,
    )
])


def main():
    spark = SparkSession.builder.appName("CryptoSentinel-Silver-Users-RGPD").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    df_bronze = spark.read.format("delta").load(BRONZE_CDC_PATH)

    df_parsed = (
        df_bronze.select(
            F.from_json(F.col("raw_value"), DEBEZIUM_ENVELOPE_SCHEMA).alias("env"),
            F.col("kafka_offset"),
            F.col("ingestion_timestamp"),
        )
        .select(
            F.col("env.payload.op").alias("cdc_op"),
            F.col("env.payload.ts_ms").alias("event_ts_ms"),
            F.coalesce(F.col("env.payload.after.trader_id"), F.col("env.payload.before.trader_id")).alias("trader_id"),
            F.col("env.payload.after.*"),
            F.col("kafka_offset"),
            F.col("ingestion_timestamp"),
        )
        # Éviter la colonne dupliquée trader_id issue de after.*
        .toDF(
            "cdc_op", "event_ts_ms", "resolved_trader_id",
            "trader_id_after", "username", "full_name", "email",
            "ip_address", "wallet_address", "country", "risk_flag",
            "updated_at_ms", "kafka_offset", "ingestion_timestamp",
        )
        .filter(F.col("resolved_trader_id").isNotNull())
    )

    # Garder uniquement le dernier événement connu par trader_id (déduplication CDC)
    w = Window.partitionBy("resolved_trader_id").orderBy(
        F.col("event_ts_ms").desc_nulls_last(),
        F.col("kafka_offset").desc_nulls_last(),
    )

    df_latest = (
        df_parsed.withColumn("rn", F.row_number().over(w))
        .filter((F.col("rn") == 1) & (F.col("cdc_op") != "d"))
    )

    # Pseudonymisation RGPD (SHA-256 + sel) & Minimisation (suppression full_name / email / IP / wallet en clair)
    df_silver_anon = df_latest.select(
        F.col("resolved_trader_id").alias("trader_id"),
        F.col("username"),
        F.sha2(F.concat_ws(":", F.col("email"), F.lit(RGPD_SALT)), 256).alias("email_hash"),
        F.sha2(F.concat_ws(":", F.col("ip_address"), F.lit(RGPD_SALT)), 256).alias("ip_hash"),
        F.sha2(F.concat_ws(":", F.col("wallet_address"), F.lit(RGPD_SALT)), 256).alias("wallet_hash"),
        F.col("country"),
        F.col("risk_flag"),
        F.to_timestamp(F.col("updated_at_ms") / 1000.0).alias("updated_at"),
        F.current_timestamp().alias("pseudonymized_at"),
    )

    (
        df_silver_anon.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(SILVER_USERS_PATH)
    )

    print(f"\n[OK] Table Silver pseudonymisée écrite : {df_silver_anon.count()} traders (zéro PII en clair !)")
    print("--- Aperçu silver/users_anon ---")
    spark.read.format("delta").load(SILVER_USERS_PATH).select(
        "trader_id", "username", "country", "risk_flag",
        F.substring("email_hash", 1, 16).alias("email_hash_16"),
        F.substring("ip_hash", 1, 16).alias("ip_hash_16"),
        F.substring("wallet_hash", 1, 16).alias("wallet_hash_16"),
    ).orderBy("trader_id").show(5, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()