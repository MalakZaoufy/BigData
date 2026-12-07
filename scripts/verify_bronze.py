from pyspark.sql import SparkSession

TABLES = [
    "s3a://lakehouse/bronze/historical_klines",
    "s3a://lakehouse/bronze/trades",
    "s3a://lakehouse/bronze/orderbook",
    "s3a://lakehouse/bronze/cdc_traders",
]

spark = SparkSession.builder.appName("VerifyBronze").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

print("\n================ RÉSUMÉ COUCHE BRONZE (DELTA LAKE) ================")
for path in TABLES:
    df = spark.read.format("delta").load(path)
    print(f"  [OK] {path:<45} -> {df.count():>10,} lignes")
print("===================================================================\n")

spark.stop()