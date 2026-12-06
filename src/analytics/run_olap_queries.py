"""Exécute sql/analytics_cube_queries.sql sur l'étoile Gold et affiche chaque résultat.

  docker exec cs-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
      --driver-memory 768m --executor-memory 1g --total-executor-cores 2 /opt/spark-apps/src/analytics/run_olap_queries.py
"""
import argparse
import os
import re
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from pyspark.sql import SparkSession  # noqa: E402

from common import config as cfg  # noqa: E402

TABLES = ["gold_fact_market_windows", "gold_dim_asset", "gold_dim_time", "gold_dim_risk_level"]
DEFAULT_SQL = os.getenv("OLAP_SQL", "/opt/spark-apps/sql/analytics_cube_queries.sql")


def split_queries(text):
    """Découpe le fichier SQL : chaque requête commence par `-- name: <titre>` et se termine par `;`."""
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
    ap = argparse.ArgumentParser(description="Joue les requêtes OLAP (CUBE, ROLLUP, GROUPING SETS) sur l'étoile Gold.")
    ap.add_argument("--sql-file", default=DEFAULT_SQL, help="fichier SQL (défaut : variable OLAP_SQL ou sql/analytics_cube_queries.sql)")
    ap.add_argument("--gold", default=cfg.GOLD, help="racine Delta de la couche Gold")
    ap.add_argument("--only", help="ne jouer que les requêtes dont le titre contient ce texte (ex. Q1)")
    ap.add_argument("--rows", type=int, default=60, help="nombre maximal de lignes affichées par requête")
    args = ap.parse_args()

    spark = SparkSession.builder.appName("CryptoSentinel-OLAP").config("spark.sql.session.timeZone", "UTC") \
        .config("spark.sql.shuffle.partitions", "4").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    for t in TABLES:
        spark.read.format("delta").load("%s/%s" % (args.gold, t)).createOrReplaceTempView(t)
    queries = split_queries(open(args.sql_file, encoding="utf-8").read())
    if args.only:
        queries = [q for q in queries if args.only in q[0]]
    print("[OLAP] %d requêtes dans %s" % (len(queries), args.sql_file))
    for name, sql in queries:
        t0 = time.time()
        print("\n=== %s ===" % name)
        spark.sql(sql).show(args.rows, truncate=False)
        print("(%.1f s)" % (time.time() - t0))
    spark.stop()


if __name__ == "__main__":
    main()
