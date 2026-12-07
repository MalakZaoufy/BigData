from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("VerifySilver").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

print("\n================ RÉSUMÉ SILVER & QUARANTAINE ================")
for path in [
    "s3a://lakehouse/silver/historical_klines_1m",
    "s3a://lakehouse/silver/trades",
    "s3a://lakehouse/silver/orderbook",
    "s3a://lakehouse/quarantine/trades_rejected",
    "s3a://lakehouse/quarantine/orderbook_rejected",
]:
    df = spark.read.format("delta").load(path)
    print(f"  [OK] {path:<47} -> {df.count():>10,} lignes")

print("\n--- Aperçu Silver Historical Klines (prêt pour Membre 2) ---")
spark.read.format("delta").load("s3a://lakehouse/silver/historical_klines_1m").select(
    "symbol", "window_start", "open", "high", "low", "close", "volume", "number_of_trades"
).show(5, truncate=False)

print("--- Contenu Quarantaine Trades (anomalies bloquées) ---")
spark.read.format("delta").load("s3a://lakehouse/quarantine/trades_rejected").select(
    "symbol", "trade_id", "price", "quantity", "rejection_reason"
).show(truncate=False)

print("--- Contenu Quarantaine Orderbook (anomalies bloquées) ---")
spark.read.format("delta").load("s3a://lakehouse/quarantine/orderbook_rejected").select(
    "symbol", "best_bid_price", "best_ask_price", "rejection_reason"
).show(truncate=False)

spark.stop()