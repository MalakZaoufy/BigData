"""Copie l'étoile Gold vers Postgres (analytics_db, schéma `analytics`) pour Superset.

Choix (à défendre) : JDBC vers Postgres plutôt qu'un Spark Thrift Server.
  + Thrift Server = un service JVM de plus en permanence (~1 Go de RAM sur 16 Go), un connecteur Hive pour Superset ;
  + Postgres tourne déjà, Superset sait s'y connecter nativement, les requêtes BI sont rapides (index) et ne mobilisent pas Spark ;
  - donnée dupliquée et rafraîchie par ce job (latence = fréquence du DAG), pas de requête ad hoc sur tout le Delta.
Prérequis : bash scripts/init_analytics_db.sh ; variables POSTGRES_USER et POSTGRES_PASSWORD (jamais écrites dans le code).

  docker exec cs-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
      --driver-memory 768m --executor-memory 1g --total-executor-cores 2 /opt/spark-apps/src/analytics/sync_gold_to_postgres.py
"""
import argparse
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from pyspark.sql import SparkSession  # noqa: E402

from common import config as cfg  # noqa: E402

TABLES = ["gold_dim_asset", "gold_dim_time", "gold_dim_risk_level", "gold_fact_market_windows"]
SCHEMA_DDL = "CREATE SCHEMA IF NOT EXISTS analytics"
INDEXES = [
    "CREATE INDEX IF NOT EXISTS ix_fact_asset ON analytics.gold_fact_market_windows (asset_key)",
    "CREATE INDEX IF NOT EXISTS ix_fact_time ON analytics.gold_fact_market_windows (time_key)",
    "CREATE INDEX IF NOT EXISTS ix_fact_risk ON analytics.gold_fact_market_windows (risk_key)",
    "CREATE INDEX IF NOT EXISTS ix_fact_window ON analytics.gold_fact_market_windows (window_start)",
]


def execute_ddl(spark, url, props, statements):
    """Exécute des DDL idempotents (IF NOT EXISTS) sur Postgres ; la connexion est toujours fermée."""
    conn = spark._jvm.java.sql.DriverManager.getConnection(url, props["user"], props["password"])
    try:
        st = conn.createStatement()
        try:
            for ddl in statements:
                st.execute(ddl)
        finally:
            st.close()
    finally:
        conn.close()


def main():
    ap = argparse.ArgumentParser(description="Copie les tables de l'étoile Gold vers Postgres (schéma analytics) par JDBC.")
    ap.add_argument("--gold", default=cfg.GOLD, help="racine Delta de la couche Gold")
    ap.add_argument("--jdbc-url", default=cfg.ANALYTICS_JDBC_URL, help="URL JDBC de analytics_db (défaut : variable ANALYTICS_JDBC_URL)")
    ap.add_argument("--tables", nargs="*", default=TABLES, help="sous-ensemble de tables à copier")
    ap.add_argument("--no-index", action="store_true", help="ne pas créer les index sur la table de faits")
    args = ap.parse_args()

    t0 = time.time()
    spark = SparkSession.builder.appName("CryptoSentinel-Sync-Postgres").config("spark.sql.session.timeZone", "UTC").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    # reWriteBatchedInserts : option du pilote PostgreSQL (regroupe les INSERT d'un lot) ; rewriteBatchedStatements est MySQL, ignoré ici.
    props = dict(cfg.jdbc_props(required=True), batchsize="20000", reWriteBatchedInserts="true")
    execute_ddl(spark, args.jdbc_url, props, [SCHEMA_DDL])
    for t in args.tables:
        df = spark.read.format("delta").load("%s/%s" % (args.gold, t)).cache()
        n = df.count()          # matérialise le cache : l'écriture JDBC ne relit pas Delta
        # overwrite + truncate : conserve la table (et les index/droits) ; seules les lignes sont remplacées.
        try:
            df.coalesce(2).write.mode("overwrite").option("truncate", "true").jdbc(args.jdbc_url, "analytics." + t, properties=props)
        finally:
            df.unpersist()
        print("[SYNC] analytics.%s : %d lignes" % (t, n), flush=True)
    if not args.no_index:
        execute_ddl(spark, args.jdbc_url, props, INDEXES)
    print("[SYNC] terminé. [TIME] %.1f s" % (time.time() - t0))
    spark.stop()


if __name__ == "__main__":
    main()
