"""Preuve de la réconciliation Lambda (à montrer en démo).

Trois contrôles sur gold_market_unified :
  1. 0 doublon sur (symbol, window_start) ;
  2. continuité à la jonction batch -> speed, par symbole (écart entre la dernière fenêtre batch et la première fenêtre speed) ;
  3. écart des features batch vs speed sur les fenêtres calculées par LES DEUX couches : doit être ~ 0 (même code, mêmes trades).
     On ignore les 36 premières minutes du speed (historique de 30 min incomplet au démarrage : écart attendu, pas un bug).

Exécution :
  docker exec cs-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
      --driver-memory 512m --executor-memory 1g --total-executor-cores 2 /opt/spark-apps/scripts/verify_lambda_reconciliation.py
Code de sortie 0 si tous les contrôles passent, 1 sinon.
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common import config as cfg  # noqa: E402
from common import features_engine as fe  # noqa: E402

_ap = argparse.ArgumentParser(description="Contrôle la réconciliation Lambda : 0 doublon, continuité batch -> speed, écart de features.")
_ap.add_argument("--gold", default=cfg.GOLD, help="racine Delta de la couche Gold")
_ap.add_argument("--max-gap-min", type=int, default=31,
                 help="trou maximal toléré à la jonction (densify comble <= 30 min ; au-delà, c'est une absence réelle de trades)")
_ap.add_argument("--warmup-skip-min", type=int, default=36, help="minutes d'échauffement du speed ignorées dans la comparaison de features")
_ap.add_argument("--tolerance", type=float, default=1e-6, help="écart relatif maximal accepté entre features batch et speed")
_args = _ap.parse_args()
GOLD, MAX_GAP_MIN, WARMUP_SKIP_MIN, TOL = _args.gold, _args.max_gap_min, _args.warmup_skip_min, _args.tolerance

spark = SparkSession.builder.appName("verify-lambda-reconciliation").config("spark.sql.session.timeZone", "UTC").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
ok = True

unified = spark.read.format("delta").load(GOLD + "/gold_market_unified")
wm = spark.read.format("delta").load(GOLD + "/_batch_watermark").orderBy(F.col("computed_at").desc()).limit(1).first()["watermark_ts"]
print("== Watermark du dernier run batch : %s ==" % wm)

# 1) doublons
dups = unified.groupBy("symbol", "window_start").count().filter("count > 1").count()
print("\n[1] doublons sur (symbol, window_start) : %d  -> %s" % (dups, "OK" if dups == 0 else "ECHEC"))
ok &= dups == 0

# 2) continuité à la jonction
print("\n[2] continuité à la jonction batch -> speed")
batch_last = unified.filter("layer_source = 'batch'").groupBy("symbol").agg(F.max("window_start").alias("last_batch"))
speed_first = unified.filter("layer_source = 'speed'").groupBy("symbol").agg(F.min("window_start").alias("first_speed"))
j = batch_last.join(speed_first, "symbol", "left").withColumn(
    "gap_min", (F.col("first_speed").cast("long") - F.col("last_batch").cast("long")) / 60.0).orderBy("symbol")
j.show(truncate=False)
bad = j.filter(F.col("first_speed").isNull() | (F.col("gap_min") > MAX_GAP_MIN)).count()
print("    symboles avec trou > %d min (ou sans speed) : %d  -> %s" % (MAX_GAP_MIN, bad, "OK" if bad == 0 else "ECHEC"))
ok &= bad == 0

# 3) écart batch vs speed sur fenêtres communes
print("\n[3] écart des features batch vs speed (fenêtres calculées par les deux couches)")
b = spark.read.format("delta").load(GOLD + "/gold_market_windows")
s = spark.read.format("delta").load(GOLD + "/gold_speed_windows")
s_start = s.groupBy("symbol").agg(F.min("window_start").alias("s0"))
common = (b.alias("b").join(s.alias("s"), ["symbol", "window_start"]).join(s_start, "symbol")
          .filter(F.col("window_start") >= F.col("s0") + F.expr("INTERVAL %d MINUTES" % WARMUP_SKIP_MIN)))
n = common.count()
print("    fenêtres comparées : %d" % n)
if n == 0:
    print("    aucune fenêtre commune assez ancienne : relancer le speed >= 40 min après un run batch -> NON CONCLUANT")
    ok = False
else:
    cols = fe.FEATURE_COLUMNS + ["vwap", "close", "volume"]
    # écart RELATIF (|a-b| / max(1,|a|)) : l'ordre des additions flottantes change le dernier chiffre des gros volumes (~1e10)
    diffs = common.select(*[F.max(F.abs(F.col("b.%s" % c) - F.col("s.%s" % c)) / F.greatest(F.lit(1.0), F.abs(F.col("b.%s" % c)))).alias(c)
                            for c in cols]).first().asDict()
    worst = 0.0
    for c in cols:
        d = diffs[c] if diffs[c] is not None else 0.0
        worst = max(worst, d)
        print("    écart relatif max %-20s = %.3e" % (c, d))
    print("    écart maximal = %.3e  -> %s" % (worst, "OK" if worst <= TOL else "ECHEC"))
    ok &= worst <= TOL

print("\n== RÉSULTAT : %s ==" % ("TOUS LES CONTRÔLES PASSENT" if ok else "ECHEC (voir ci-dessus)"))
spark.stop()
sys.exit(0 if ok else 1)
