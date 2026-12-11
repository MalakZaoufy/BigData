"""Purge périodique RGPD (Art. 5(1)(e) — Limitation de la conservation) sur la couche Bronze Delta Lake.

Supprime les enregistrements expirés des tables Delta Bronze (`bronze/trades`, `bronze/orderbook`,
`bronze/cdc_traders`) selon une durée de rétention configurable, exécute `VACUUM` pour purger
physiquement les anciens fichiers Parquet dans MinIO, et journalise la preuve d'exécution sans PII
dans `s3a://lakehouse/gold/gdpr_retention_log`.

Exécution dans cs-spark-master :
  docker exec cs-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
    --driver-memory 768m --executor-memory 1g --total-executor-cores 2 \
    /opt/spark-apps/src/governance/retention_cleanup.py --retention-days 90 --dry-run
"""
import argparse
import os
import uuid
from datetime import datetime, timezone

DEFAULT_BUCKET = os.getenv("LAKEHOUSE_BUCKET", "lakehouse")
DEFAULT_TABLES = ["bronze/trades", "bronze/orderbook", "bronze/cdc_traders"]
LEGAL_BASIS = "RGPD Art. 5(1)(e) - Limitation de la conservation (purge Bronze)"


def validate_retention_args(retention_days, vacuum_hours):
    """Vérifie la validité des paramètres de rétention et de VACUUM."""
    if not isinstance(retention_days, int) or retention_days < 1:
        raise ValueError("retention_days doit etre un entier >= 1 (recu: %r)" % (retention_days,))
    if not isinstance(vacuum_hours, int) or vacuum_hours < 0:
        raise ValueError("vacuum_hours doit etre un entier >= 0 (recu: %r)" % (vacuum_hours,))


def build_cutoff_condition(retention_days, ts_col="ingestion_timestamp"):
    """Construit le prédicat SQL Spark identifiant les lignes Bronze expirées."""
    validate_retention_args(retention_days, 0)
    if not ts_col.replace("_", "").isalnum():
        raise ValueError("Nom de colonne timestamp invalide : %r" % (ts_col,))
    return "%s < current_timestamp() - INTERVAL %d DAYS" % (ts_col, retention_days)


def parse_args(argv=None):
    """Analyse les arguments CLI du job de rétention RGPD."""
    ap = argparse.ArgumentParser(description="Purge périodique RGPD des tables Delta Bronze expirées.")
    ap.add_argument("--retention-days", type=int, default=90, help="durée de conservation Bronze en jours (défaut : 90)")
    ap.add_argument("--vacuum-hours", type=int, default=168, help="fenêtre de rétention Delta VACUUM en heures (défaut : 168 = 7 jours)")
    ap.add_argument("--tables", nargs="+", default=DEFAULT_TABLES, help="tables Bronze relatives au bucket lakehouse")
    ap.add_argument("--lakehouse", default="s3a://%s" % DEFAULT_BUCKET, help="racine S3A du Lakehouse (défaut : s3a://lakehouse)")
    ap.add_argument("--dry-run", action="store_true", help="compte les lignes expirées sans supprimer ni exécuter VACUUM")
    ap.add_argument("--no-audit", action="store_true", help="ne pas écrire dans gold/gdpr_retention_log")
    return ap.parse_args(argv)


def cleanup_table(spark, table_path, retention_days, vacuum_hours, dry_run):
    """Analyse et purge (si non dry-run) une table Delta Bronze donnée. Retourne un dict de résumé."""
    from delta.tables import DeltaTable

    if not DeltaTable.isDeltaTable(spark, table_path):
        print("[SKIP] Table Delta absente : %s" % table_path)
        return {
            "table_path": table_path,
            "rows_expired": 0,
            "rows_deleted": 0,
            "vacuum_executed": False,
            "status": "SKIPPED_ABSENT",
        }

    df = spark.read.format("delta").load(table_path)
    if "ingestion_timestamp" not in df.columns:
        print("[SKIP] Colonne ingestion_timestamp absente dans : %s" % table_path)
        return {
            "table_path": table_path,
            "rows_expired": 0,
            "rows_deleted": 0,
            "vacuum_executed": False,
            "status": "SKIPPED_NO_TS_COL",
        }

    cond = build_cutoff_condition(retention_days, "ingestion_timestamp")
    rows_expired = df.filter(cond).count()

    if dry_run:
        print("[DRY-RUN] %s : %d ligne(s) expirée(s) (> %d jours), aucune suppression effectuée." % (table_path, rows_expired, retention_days))
        return {
            "table_path": table_path,
            "rows_expired": rows_expired,
            "rows_deleted": 0,
            "vacuum_executed": False,
            "status": "DRY_RUN",
        }

    dt = DeltaTable.forPath(spark, table_path)
    if rows_expired > 0:
        dt.delete(cond)
        dt.vacuum(vacuum_hours)
        print("[PURGE] %s : %d ligne(s) supprimée(s) + VACUUM(%dh) exécuté." % (table_path, rows_expired, vacuum_hours))
        return {
            "table_path": table_path,
            "rows_expired": rows_expired,
            "rows_deleted": rows_expired,
            "vacuum_executed": True,
            "status": "PURGED",
        }

    print("[OK] %s : 0 ligne expirée (> %d jours)." % (table_path, retention_days))
    return {
        "table_path": table_path,
        "rows_expired": 0,
        "rows_deleted": 0,
        "vacuum_executed": False,
        "status": "NO_EXPIRED_ROWS",
    }


def write_retention_audit(spark, audit_path, run_id, retention_days, dry_run, results):
    """Enregistre la preuve d'exécution de la rétention RGPD (sans aucune PII) dans Delta Lake."""
    from pyspark.sql.types import BooleanType, IntegerType, LongType, StringType, StructField, StructType

    now_iso = datetime.now(timezone.utc).isoformat()
    rows = [
        (
            run_id,
            r["table_path"],
            int(retention_days),
            int(r["rows_expired"]),
            int(r["rows_deleted"]),
            bool(r["vacuum_executed"]),
            bool(dry_run),
            r["status"],
            LEGAL_BASIS,
            now_iso,
        )
        for r in results
    ]
    schema = StructType([
        StructField("run_id", StringType(), False),
        StructField("table_path", StringType(), False),
        StructField("retention_days", IntegerType(), False),
        StructField("rows_expired", LongType(), False),
        StructField("rows_deleted", LongType(), False),
        StructField("vacuum_executed", BooleanType(), False),
        StructField("dry_run", BooleanType(), False),
        StructField("status", StringType(), False),
        StructField("legal_basis", StringType(), False),
        StructField("executed_at_utc", StringType(), False),
    ])
    df_audit = spark.createDataFrame(rows, schema=schema)
    df_audit.write.format("delta").mode("append").save(audit_path)
    print("[AUDIT] %d ligne(s) enregistrée(s) dans %s (sans PII)." % (len(rows), audit_path))


def main(argv=None):
    """Point d'entrée principal du job Spark de rétention RGPD."""
    args = parse_args(argv)
    validate_retention_args(args.retention_days, args.vacuum_hours)

    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder
        .appName("CryptoSentinel-GDPR-Retention-Cleanup")
        .config("spark.sql.session.timeZone", "UTC")
    )
    if args.vacuum_hours < 168:
        builder = builder.config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    run_id = str(uuid.uuid4())
    root = args.lakehouse.rstrip("/")
    audit_path = "%s/gold/gdpr_retention_log" % root
    print(
        "\n================ RÉTENTION RGPD BRONZE (run=%s | retention=%dj | dry_run=%s) ================"
        % (run_id[:8], args.retention_days, args.dry_run)
    )

    results = []
    for rel in args.tables:
        path = "%s/%s" % (root, rel.lstrip("/"))
        results.append(cleanup_table(spark, path, args.retention_days, args.vacuum_hours, args.dry_run))

    if not args.no_audit and results:
        write_retention_audit(spark, audit_path, run_id, args.retention_days, args.dry_run, results)

    print("================================================================================================\n")
    spark.stop()


if __name__ == "__main__":
    main()
