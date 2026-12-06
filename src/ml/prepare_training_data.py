"""Prépare gold/ml_training_set : features + labels + épisodes synthétiques + split chronologique strict.

Entrée  : s3a://lakehouse/gold/gold_market_windows (sortie du Batch Layer)
Sortie  : s3a://lakehouse/gold/ml_training_set (Delta, partitionné par `split`)

Points clés (à défendre à l'oral) :
* Le futur sert UNIQUEMENT au label (ml/labeling.py) ; les features restent calculées sur le passé.
* Split chronologique strict 80/20 à une date (jour) : le test est postérieur au train. Les lignes du train situées dans
  les `horizon` minutes avant la coupure sont purgées (embargo) : leur label regarde dans la période de test.
* Classe rare : sur 3 mois réels, les seuils « de manuel » ne donnent que 4 épisodes. Les seuils sont calibrés
  (cf. labeling.py) et des épisodes SYNTHÉTIQUES contrôlés (colonne is_synthetic) équilibrent la classe.
  Un épisode = un segment réel de 90 min dans lequel on injecte un pump (puis un dump, sauf « hard negatives »
  = pump sans dump). Les features sont RECALCULÉES par compute_features sur la série modifiée.
  Épisodes train pris dans la période train, épisodes test dans la période test (aucune fuite).
* Le test est évalué avec ET sans synthétiques (colonne is_synthetic) dans train_pump_dump.py.

Exécution :
  docker exec cs-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
      --driver-memory 768m --executor-memory 1g --total-executor-cores 2 \
      /opt/spark-apps/src/ml/prepare_training_data.py
"""
import argparse
import os
import sys
import time
from datetime import datetime

import numpy as np

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from pyspark.sql import SparkSession, Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import (  # noqa: E402
    DoubleType, LongType, StringType, StructField, StructType,
)

from common import features_engine as fe  # noqa: E402
from common import config as cfg  # noqa: E402
from ml import labeling  # noqa: E402

GOLD_WINDOWS = cfg.GOLD + "/gold_market_windows"
TRAINING_SET = cfg.GOLD + "/ml_training_set"

EPISODE_BARS = 90        # longueur d'un épisode synthétique (minutes)
PUMP_START = 45          # indice de début du pump (45 min d'historique avant)
KEEP_FROM = 43           # on garde l'épisode à partir de PUMP_START-2 (avant : doublon exact de données réelles)

EP_SCHEMA = StructType([
    StructField("episode_id", StringType()), StructField("series_id", StringType()),
    StructField("symbol", StringType()), StructField("ts", LongType()),
    StructField("open", DoubleType()), StructField("high", DoubleType()), StructField("low", DoubleType()),
    StructField("close", DoubleType()), StructField("volume", DoubleType()),
    StructField("quote_asset_volume", DoubleType()), StructField("number_of_trades", LongType()),
    StructField("taker_buy_base_vol", DoubleType()), StructField("taker_buy_quote_vol", DoubleType()),
])


# ----------------------------------------------------------------------------- épisodes synthétiques
def sample_episode_starts(rng, n, lo_ts, hi_ts):
    """Tire n (symbole, début) uniformes dans [lo_ts, hi_ts - 90 min]."""
    hi = hi_ts - EPISODE_BARS * 60
    out = []
    for _ in range(n):
        sym = fe.SYMBOLS[rng.randint(len(fe.SYMBOLS))]
        start = int(rng.randint(lo_ts // 60, hi // 60)) * 60
        out.append((sym, start))
    return out


def synthesize(rows, rng, with_dump):
    """rows : 90 tuples (ts, open, high, low, close, volume, qav, trades, taker, takerq) triées. Retourne les nouvelles lignes."""
    arr = np.array(rows, dtype=float)
    ts, o, h, l, c, vol, qav, trd, tk, tkq = [arr[:, i] for i in range(10)]
    n = len(arr)
    base_ratio = np.where(vol > 0, tk / np.maximum(vol, 1e-12), 0.5)
    med_vol = max(float(np.median(vol[:PUMP_START])), 1e-9)
    med_trd = max(float(np.median(trd[:PUMP_START])), 1.0)

    mult = np.ones(n)
    vm = np.ones(n)                    # multiplicateur de volume
    buy = base_ratio.copy()
    dp = int(rng.randint(3, 7))
    amp = float(rng.uniform(0.03, 0.12))
    peak_vol = float(rng.uniform(8, 30))
    for k in range(dp):
        i = PUMP_START + k
        frac = (k + 1) / dp
        mult[i] = 1.0 + amp * frac ** 1.3
        vm[i] = 2.0 + (peak_vol - 2.0) * frac ** 2          # le volume culmine sur la dernière bougie du pump
        buy[i] = rng.uniform(0.72, 0.95)
    top = 1.0 + amp
    end_pump = PUMP_START + dp
    if with_dump:
        dd = int(rng.randint(5, 11))
        drop = float(rng.uniform(0.025, 0.09))
        dump_vol = float(rng.uniform(3, 10))
        for j in range(dd):
            i = end_pump + j
            if i >= n:
                break
            frac = (j + 1) / dd
            mult[i] = top * (1.0 - drop * frac)
            vm[i] = 1.0 + (dump_vol - 1.0) * (1.0 - frac)
            buy[i] = rng.uniform(0.15, 0.40)
        mult[min(end_pump + dd, n):] = top * (1.0 - drop)
    else:
        mult[end_pump:] = top

    out = []
    for i in range(n):
        m = mult[i]
        touched = vm[i] > 1.0
        v = max(vol[i], med_vol) * vm[i] if touched else vol[i]
        t = int(max(trd[i], med_trd) * vm[i] * rng.uniform(0.4, 1.0)) if touched else int(trd[i])
        t = max(t, 1) if touched else t
        oo, hh, ll, cc = o[i] * m, h[i] * m, l[i] * m, c[i] * m
        qv = v * cc if touched else qav[i] * m
        tb = v * buy[i] if touched else tk[i]
        tbq = tb * cc if touched else tkq[i] * m
        out.append((int(ts[i]), float(oo), float(hh), float(ll), float(cc), float(v), float(qv), t, float(tb), float(tbq)))
    return out


def build_synthetic(spark, gold, rng, split_ts, lo_ts, hi_ts, n_train, n_test, hard_ratio, thr):
    """Construit les épisodes synthétiques de pump & dump à partir de segments réels de 90 minutes, puis recalcule les features."""
    starts = [("train",) + s for s in sample_episode_starts(rng, n_train, lo_ts, split_ts - 15 * 60)]
    starts += [("test",) + s for s in sample_episode_starts(rng, n_test, split_ts, hi_ts)]
    meta = []
    for idx, (split, sym, start) in enumerate(starts):
        meta.append(("E%04d" % idx, split, sym, start, bool(rng.rand() >= hard_ratio)))

    ep_df = spark.createDataFrame([(m[0], m[2], m[3]) for m in meta], ["episode_id", "e_symbol", "e_start"])
    src = (
        gold.filter(F.col("bar_source") == "binance_klines")
        .join(F.broadcast(ep_df), (gold.symbol == ep_df.e_symbol)
              & (F.col("window_start").cast("long") >= F.col("e_start"))
              & (F.col("window_start").cast("long") < F.col("e_start") + EPISODE_BARS * 60))
        .select("episode_id", "symbol", F.col("window_start").cast("long").alias("ts"), "open", "high", "low", "close",
                "volume", "quote_asset_volume", "number_of_trades", "taker_buy_base_vol", "taker_buy_quote_vol")
        .collect()
    )
    by_ep = {}
    for r in src:
        by_ep.setdefault(r["episode_id"], []).append(
            (r["ts"], r["open"], r["high"], r["low"], r["close"], r["volume"], r["quote_asset_volume"],
             r["number_of_trades"], r["taker_buy_base_vol"], r["taker_buy_quote_vol"]))

    rows, kept, skipped = [], 0, 0
    sym_of = {m[0]: m[2] for m in meta}
    for ep_id, _split, sym, _start, with_dump in meta:
        bars = sorted(by_ep.get(ep_id, []))
        if len(bars) != EPISODE_BARS:
            skipped += 1
            continue
        kept += 1
        new = synthesize(bars, rng, with_dump)
        for (ts, oo, hh, ll, cc, v, qv, t, tb, tbq) in new:
            rows.append((ep_id, "%s#%s" % (sym, ep_id), sym, ts, oo, hh, ll, cc, v, qv, t, tb, tbq))
    print("[INFO] épisodes synthétiques générés : %d (ignorés faute de 90 barres : %d)" % (kept, skipped))

    ep = spark.createDataFrame(rows, EP_SCHEMA)
    bars = (
        ep.withColumn("window_start", F.timestamp_seconds("ts"))
        .withColumn("window_end", F.expr("window_start + INTERVAL 59999 MILLISECONDS"))
    )
    feats = fe.compute_features(bars, series_col="series_id")
    labeled = labeling.add_labels(feats, series_col="series_id", **thr)
    # On ne garde que l'épisode lui-même : avant PUMP_START-2 ce sont des doublons exacts de données réelles.
    wsl = F.col("window_start").cast("long")
    labeled = labeled.withColumn("_first_ts", F.min(wsl).over(Window.partitionBy("series_id"))).filter(
        wsl >= F.col("_first_ts") + KEEP_FROM * 60).drop("_first_ts")
    split_df = spark.createDataFrame([(m[0], m[1], m[4]) for m in meta], ["episode_id", "split", "with_dump"])
    return labeled.join(F.broadcast(split_df), "episode_id").drop("series_id")


# ----------------------------------------------------------------------------- main
def main():
    ap = argparse.ArgumentParser(description="Prépare gold/ml_training_set")
    ap.add_argument("--gold", default=GOLD_WINDOWS)
    ap.add_argument("--out", default=TRAINING_SET)
    ap.add_argument("--pump-return", type=float, default=labeling.DEFAULT_PUMP_RETURN)
    ap.add_argument("--zscore", type=float, default=labeling.DEFAULT_ZSCORE)
    ap.add_argument("--drawdown", type=float, default=labeling.DEFAULT_DRAWDOWN)
    ap.add_argument("--horizon-min", type=int, default=labeling.DEFAULT_HORIZON_MIN)
    ap.add_argument("--synthetic-train", type=int, default=120, help="épisodes synthétiques dans la période train")
    ap.add_argument("--synthetic-test", type=int, default=40, help="épisodes synthétiques dans la période test")
    ap.add_argument("--hard-negative-ratio", type=float, default=0.3, help="part d'épisodes pump SANS dump")
    ap.add_argument("--test-fraction", type=float, default=0.2)
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()
    thr = dict(pump_return=args.pump_return, zscore=args.zscore, drawdown=args.drawdown, horizon_min=args.horizon_min)

    t0 = time.time()
    spark = (SparkSession.builder.appName("CryptoSentinel-Prepare-Training")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    rng = np.random.RandomState(args.seed)

    gold = spark.read.format("delta").load(args.gold).filter("layer_source = 'batch'")

    # --- coupure chronologique à une DATE (minuit UTC) au quantile 80 % des fenêtres
    q = gold.filter("bar_source = 'binance_klines'").agg(
        F.expr("percentile_approx(cast(window_start as long), %f)" % (1 - args.test_fraction)).alias("q"),
        F.min(F.col("window_start").cast("long")).alias("lo"), F.max(F.col("window_start").cast("long")).alias("hi"),
    ).first()
    split_ts = int(q["q"]) - (int(q["q"]) % 86400)
    lo_ts, hi_ts = int(q["lo"]), int(q["hi"])
    print("[INFO] coupure train/test (UTC) : %s" % datetime.utcfromtimestamp(split_ts).isoformat())
    print("[INFO] seuils label : %s" % thr)

    # --- lignes réelles + labels (le futur ne sert qu'ici)
    real = labeling.add_labels(gold, series_col="symbol", **thr).filter("label_valid")
    embargo = args.horizon_min * 60
    wsl = F.col("window_start").cast("long")
    real = (
        real.withColumn("split", F.when(wsl >= split_ts, "test").otherwise("train"))
        .filter(~((wsl >= split_ts - embargo) & (wsl < split_ts)))      # embargo : purge du train juste avant la coupure
        .withColumn("is_synthetic", F.lit(False)).withColumn("episode_id", F.lit(None).cast("string"))
    )

    cols = ["symbol", "window_start", "split", "is_synthetic", "episode_id", "category", "market_session", "close"] \
        + fe.FEATURE_COLUMNS + ["label_pump_dump", "target_future_vol_5m"]
    real_sel = real.select(*cols)

    if args.synthetic_train + args.synthetic_test > 0:
        syn = build_synthetic(spark, gold, rng, split_ts, lo_ts, hi_ts, args.synthetic_train, args.synthetic_test,
                              args.hard_negative_ratio, thr)
        syn = syn.filter("label_valid").withColumn("is_synthetic", F.lit(True)).select(*cols)
        full = real_sel.unionByName(syn)
    else:
        full = real_sel

    full.write.format("delta").mode("overwrite").option("overwriteSchema", "true").partitionBy("split").save(args.out)

    # --- rapport : distribution des classes
    ts = spark.read.format("delta").load(args.out).cache()
    print("\n===== DISTRIBUTION DES CLASSES (label_pump_dump) =====")
    ts.groupBy("split", "is_synthetic").agg(
        F.count("*").alias("lignes"), F.sum("label_pump_dump").alias("positifs"),
        F.round(F.avg("label_pump_dump") * 100, 4).alias("pct_positifs"),
    ).orderBy("split", "is_synthetic").show(truncate=False)
    print("Positifs RÉELS par catégorie et split :")
    ts.filter("not is_synthetic and label_pump_dump = 1").groupBy("split", "category").count().orderBy("split", "category").show()
    n_pos_syn = ts.filter("is_synthetic and label_pump_dump = 1").count()
    n_pos_real = ts.filter("not is_synthetic and label_pump_dump = 1").count()
    print("[INFO] part des positifs synthétiques : %.1f %% (%d synthétiques / %d réels)"
          % (100.0 * n_pos_syn / max(n_pos_syn + n_pos_real, 1), n_pos_syn, n_pos_real))
    print("[TIME] %.1f s" % (time.time() - t0))
    spark.stop()


if __name__ == "__main__":
    main()
