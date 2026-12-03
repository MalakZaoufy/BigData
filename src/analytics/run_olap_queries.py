"""Exécute sql/analytics_cube_queries.sql sur l'étoile Gold et affiche chaque résultat.

  docker exec cs-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
      --driver-memory 768m --executor-memory 1g --total-executor-cores 2 /opt/spark-apps/src/analytics/run_olap_queries.py
"""
import os
import re
import sys
import time

from pyspark.sql import SparkSession

GOLD = "s3a://lakehouse/gold"
TABLES = ["gold_fact_market_windows", "gold_dim_asset", "gold_dim_time", "gold_dim_risk_level"]
SQL_FILE = os.getenv("OLAP_SQL", "/opt/spark-apps/sql/analytics_cube_queries.sql")


def split_queries(text):
    out, name, buf = [], None, []
    for line in text.splitlines():
        m = re.match(r"--\s*name:\s*(.*)", line)
        if m:
            name, buf = m.group(1).strip(), []
        elif name is not None and not line.strip().startswith("--"):
            buf.append(line)
            if line.rstrip().endswith(";"):
                out.append((name, "\n".join(buf).rstrip().rstrip(";")))
                name, buf = None, []
    return out


def main():
    spark = SparkSession.builder.appName("CryptoSentinel-OLAP").config("spark.sql.session.timeZone", "UTC") \
        .config("spark.sql.shuffle.partitions", "4").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    for t in TABLES:
        spark.read.format("delta").load("%s/%s" % (GOLD, t)).createOrReplaceTempView(t)
    queries = split_queries(open(SQL_FILE, encoding="utf-8").read())
    print("[OLAP] %d requêtes trouvées dans %s" % (len(queries), SQL_FILE))
    for name, sql in queries:
        t0 = time.time()
        print("\n=== %s ===" % name)
        df = spark.sql(sql)
        df.show(60, truncate=False)
        print("(%.1f s)" % (time.time() - t0))
    spark.stop()


if __name__ == "__main__":
    main()
