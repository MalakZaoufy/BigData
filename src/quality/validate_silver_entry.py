import os
import great_expectations as gx
from great_expectations.data_context import FileDataContext
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, LongType, BooleanType
)

GX_PROJECT_DIR = "/opt/spark-apps/great_expectations"
GX_CONTEXT_DIR = "/opt/spark-apps/great_expectations/gx"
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


def get_gx_context():
    yml_path = os.path.join(GX_CONTEXT_DIR, "great_expectations.yml")
    if not os.path.exists(yml_path):
        print(f"[GX] Initialisation du DataContext dans {GX_CONTEXT_DIR}...")
        FileDataContext.create(project_root_dir=GX_PROJECT_DIR)
    return gx.get_context(context_root_dir=GX_CONTEXT_DIR)


def get_or_create_asset(datasource, asset_name: str):
    try:
        return datasource.get_asset(asset_name)
    except LookupError:
        return datasource.add_dataframe_asset(name=asset_name)


def run_suite(context, datasource, asset_name: str, suite_name: str, df, define_rules_fn):
    asset = get_or_create_asset(datasource, asset_name)
    batch_request = asset.build_batch_request(dataframe=df)

    context.add_or_update_expectation_suite(expectation_suite_name=suite_name)
    validator = context.get_validator(
        batch_request=batch_request,
        expectation_suite_name=suite_name,
    )
    define_rules_fn(validator)
    validator.save_expectation_suite(discard_failed_expectations=False)

    checkpoint = context.add_or_update_checkpoint(
        name=f"cp_{suite_name}",
        config_version=1.0,
        class_name="SimpleCheckpoint",
    )
    result = checkpoint.run(
        validations=[
            {
                "batch_request": batch_request,
                "expectation_suite_name": suite_name,
            }
        ]
    )

    stats = list(result.run_results.values())[0]["validation_result"]["statistics"]
    status = "PASS (100% conforme)" if result.success else "ANOMALIES DÉTECTÉES (-> Quarantaine)"
    print(
        f"  [{status}] {suite_name:<25} | "
        f"Règles réussies: {stats['successful_expectations']}/{stats['evaluated_expectations']} "
        f"({stats['success_percent']:.1f}%)"
    )
    return result.success


def main():
    spark = SparkSession.builder.appName("CryptoSentinel-GX-Silver-Gate").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    context = get_gx_context()
    datasource = context.sources.add_or_update_spark(name="cryptosentinel_spark")

    print("\n========== CONTRÔLES QUALITÉ GREAT EXPECTATIONS (ENTRÉE SILVER) ==========")

    # 1. Validation Bronze Trades (live + simulateur + bad_data)
    df_trades = (
        spark.read.format("delta").load("s3a://lakehouse/bronze/trades")
        .select(F.from_json(F.col("raw_value"), TRADES_JSON_SCHEMA).alias("d"))
        .select("d.*")
    )

    def rules_trades(v):
        v.expect_column_values_to_not_be_null("symbol")
        v.expect_column_values_to_be_in_set("symbol", VALID_SYMBOLS)
        v.expect_column_values_to_not_be_null("trade_id")
        v.expect_column_values_to_be_between("price", min_value=0, strict_min=True)
        v.expect_column_values_to_be_between("quantity", min_value=0, strict_min=True)
        v.expect_compound_columns_to_be_unique(["symbol", "trade_id"])

    run_suite(context, datasource, "asset_bronze_trades", "suite_market_trades", df_trades, rules_trades)

    # 2. Validation Bronze Orderbook
    df_book = (
        spark.read.format("delta").load("s3a://lakehouse/bronze/orderbook")
        .select(F.from_json(F.col("raw_value"), ORDERBOOK_JSON_SCHEMA).alias("d"))
        .select("d.*")
    )

    def rules_orderbook(v):
        v.expect_column_values_to_not_be_null("symbol")
        v.expect_column_values_to_be_in_set("symbol", VALID_SYMBOLS)
        v.expect_column_values_to_be_between("best_bid_price", min_value=0, strict_min=True)
        v.expect_column_values_to_be_between("best_ask_price", min_value=0, strict_min=True)
        v.expect_column_pair_values_a_to_be_greater_than_b(
            "best_ask_price", "best_bid_price", or_equal=True
        )

    run_suite(context, datasource, "asset_bronze_orderbook", "suite_orderbook", df_book, rules_orderbook)

    # 3. Validation Bronze Historical Klines (312 480 lignes)
    df_klines = (
        spark.read.format("delta").load("s3a://lakehouse/bronze/historical_klines")
        .select(
            F.col("symbol"),
            F.col("open").cast("double").alias("open"),
            F.col("high").cast("double").alias("high"),
            F.col("low").cast("double").alias("low"),
            F.col("close").cast("double").alias("close"),
            F.col("volume").cast("double").alias("volume"),
        )
    )

    def rules_klines(v):
        v.expect_column_values_to_be_in_set("symbol", VALID_SYMBOLS)
        v.expect_column_values_to_be_between("open", min_value=0, strict_min=True)
        v.expect_column_values_to_be_between("close", min_value=0, strict_min=True)
        v.expect_column_values_to_be_between("volume", min_value=0)
        v.expect_column_pair_values_a_to_be_greater_than_b("high", "low", or_equal=True)

    run_suite(context, datasource, "asset_bronze_klines", "suite_historical_klines", df_klines, rules_klines)

    # Construire les Data Docs HTML
    context.build_data_docs()
    print("==========================================================================")
    print("[OK] Rapport HTML Great Expectations généré dans :")
    print("     great_expectations/uncommitted/data_docs/local_site/index.html\n")
    spark.stop()


if __name__ == "__main__":
    main()