import argparse
import uuid
from datetime import datetime, timezone
from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BRONZE_CDC_PATH = "s3a://lakehouse/bronze/cdc_traders"
SILVER_USERS_PATH = "s3a://lakehouse/silver/users_anon"
GOLD_AUDIT_PATH = "s3a://lakehouse/gold/gdpr_audit_log"


def main():
    parser = argparse.ArgumentParser(description="Exécution du Droit à l'oubli (Art. 17 RGPD) sur Delta Lake")
    parser.add_argument("--trader-id", type=int, required=True, help="Identifiant du trader à effacer")
    args = parser.parse_args()
    tid = args.trader_id

    spark = (
        SparkSession.builder
        .appName(f"CryptoSentinel-GDPR-Erase-{tid}")
        # Autorise VACUUM(0) pour démontrer la purge physique immédiate du Time Travel
        .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    print(f"\n================ DROIT À L'OUBLI RGPD (Art. 17) — trader_id={tid} ================")

    # 1. État AVANT suppression
    bronze_before = (
        spark.read.format("delta").load(BRONZE_CDC_PATH)
        .filter(
            (F.get_json_object("raw_value", "$.payload.after.trader_id") == str(tid))
            | (F.get_json_object("raw_value", "$.payload.before.trader_id") == str(tid))
        )
        .count()
    )
    silver_before = (
        spark.read.format("delta").load(SILVER_USERS_PATH)
        .filter(F.col("trader_id") == tid)
        .count()
    )
    print(f"[AVANT] Présence trader_id={tid} -> Bronze: {bronze_before} ligne(s) | Silver: {silver_before} ligne(s)")

    # 2. Suppression logique ACID (DELETE) dans Bronze & Silver
    dt_bronze = DeltaTable.forPath(spark, BRONZE_CDC_PATH)
    dt_bronze.delete(
        f"get_json_object(raw_value, '$.payload.after.trader_id') = '{tid}' "
        f"OR get_json_object(raw_value, '$.payload.before.trader_id') = '{tid}'"
    )

    dt_silver = DeltaTable.forPath(spark, SILVER_USERS_PATH)
    dt_silver.delete(f"trader_id = {tid}")
    print("[STEP 1] Delta DELETE exécuté sur Bronze et Silver.")

    # 3. Purge physique (VACUUM 0h) pour supprimer les anciens fichiers Parquet du Time Travel
    dt_bronze.vacuum(0)
    dt_silver.vacuum(0)
    print("[STEP 2] Delta VACUUM(0) exécuté -> anciens fichiers Parquet (Time Travel) purgés physiquement de MinIO.")

    # 4. Vérification APRÈS suppression
    bronze_after = (
        spark.read.format("delta").load(BRONZE_CDC_PATH)
        .filter(
            (F.get_json_object("raw_value", "$.payload.after.trader_id") == str(tid))
            | (F.get_json_object("raw_value", "$.payload.before.trader_id") == str(tid))
        )
        .count()
    )
    silver_after = (
        spark.read.format("delta").load(SILVER_USERS_PATH)
        .filter(F.col("trader_id") == tid)
        .count()
    )
    print(f"[APRÈS] Présence trader_id={tid} -> Bronze: {bronze_after} ligne(s) | Silver: {silver_after} ligne(s)")

    # 5. Journal d'audit RGPD (sans aucune donnée personnelle !)
    audit_row = [(
        str(uuid.uuid4()),
        tid,
        "bronze/cdc_traders,silver/users_anon",
        bronze_before,
        silver_before,
        True,
        "RGPD Art. 17 - Droit a l'effacement",
        datetime.now(timezone.utc).isoformat(),
    )]
    df_audit = spark.createDataFrame(
        audit_row,
        [
            "request_id", "erased_trader_id", "tables_purged",
            "bronze_rows_deleted", "silver_rows_deleted", "vacuum_executed",
            "legal_basis", "executed_at_utc",
        ],
    )
    df_audit.write.format("delta").mode("append").save(GOLD_AUDIT_PATH)

    print("\n--- Preuve d'audit enregistrée dans gold/gdpr_audit_log (sans PII) ---")
    spark.read.format("delta").load(GOLD_AUDIT_PATH).show(truncate=False)
    print("==================================================================================\n")
    spark.stop()


if __name__ == "__main__":
    main()