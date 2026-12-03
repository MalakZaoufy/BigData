"""Copie l'étoile Gold vers Postgres (analytics_db, schéma `analytics`) pour Superset.

Choix (à défendre) : JDBC vers Postgres plutôt qu'un Spark Thrift Server.
  + Thrift Server = un service JVM de plus en permanence (~1 Go de RAM sur 16 Go), un connecteur Hive pour Superset ;
  + Postgres tourne déjà, Superset sait s'y connecter nativement, les requêtes BI sont rapides (index) et ne mobilisent pas Spark ;
  - donnée dupliquée et rafraîchie par ce job (latence = fréquence du DAG), pas de requête ad hoc sur tout le Delta.
Prérequis : bash scripts/init_analytics_db.sh

  docker exec cs-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
      --driver-memory 768m --executor-memory 1g --total-executor-cores 2 /opt/spark-apps/src/analytics/sync_gold_to_postgres.py
"""
import os
import time

from pyspark.sql import SparkSession

GOLD = "s3a://lakehouse/gold"
URL = "jdbc:postgresql://postgres:5432/analytics_db"
TABLES = ["gold_dim_asset", "gold_dim_time", "gold_dim_risk_level", "gold_fact_market_windows"]
INDEXES = [
    "CREATE INDEX IF NOT EXISTS ix_fact_asset ON analytics.gold_fact_market_windows (asset_key)",
    "CREATE INDEX IF NOT EXISTS ix_fact_time ON analytics.gold_fact_market_windows (time_key)",
    "CREATE INDEX IF NOT EXISTS ix_fact_risk ON analytics.gold_fact_market_windows (risk_key)",
    "CREATE INDEX IF NOT EXISTS ix_fact_window ON analytics.gold_fact_market_windows (window_start)",
]


def main():
    t0 = time.time()
    spark = SparkSession.builder.appName("CryptoSentinel-Sync-Postgres").config("spark.sql.session.timeZone", "UTC").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    props = {"user": os.environ["POSTGRES_USER"], "password": os.environ["POSTGRES_PASSWORD"], "driver": "org.postgresql.Driver",
             "batchsize": "20000", "rewriteBatchedStatements": "true"}
    for t in TABLES:
        df = spark.read.format("delta").load("%s/%s" % (GOLD, t))
        n = df.count()
        # overwrite + truncate : conserve la table (et les index/droits) ; seules les lignes sont remplacées.
        df.coalesce(2).write.mode("overwrite").option("truncate", "true").jdbc(URL, "analytics." + t, properties=props)
        print("[SYNC] analytics.%s : %d lignes" % (t, n), flush=True)
    jvm = spark._jvm
    conn = jvm.java.sql.DriverManager.getConnection(URL, props["user"], props["password"])
    st = conn.createStatement()
    for ddl in INDEXES:
        st.execute(ddl)
    conn.close()
    print("[SYNC] index créés. [TIME] %.1f s" % (time.time() - t0))
    spark.stop()


if __name__ == "__main__":
    main()
