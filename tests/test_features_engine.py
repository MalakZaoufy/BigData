"""Tests du moteur de features (exécutés DANS le conteneur Spark : scripts/run_tests.sh).

Preuves visées :
  1. trades_to_bars_1m redonne la bonne bougie sur des trades connus ;
  2. les features sont identiques que l'entrée vienne de klines ou de trades équivalents (anti-duplication Lambda) ;
  3. aucune feature n'utilise de donnée future.
"""
import math
import os
import sys
from datetime import datetime, timedelta

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import (  # noqa: E402
    BooleanType, DoubleType, LongType, StringType, StructField, StructType, TimestampType,
)

from common import features_engine as fe  # noqa: E402

T0 = datetime(2026, 12, 1, 0, 0, 0)  # début de série, minute pleine, UTC

TRADES_SCHEMA = StructType([
    StructField("symbol", StringType()),
    StructField("trade_id", LongType()),
    StructField("price", DoubleType()),
    StructField("quantity", DoubleType()),
    StructField("quote_volume", DoubleType()),
    StructField("is_buyer_maker", BooleanType()),
    StructField("trade_time", TimestampType()),
])

BARS_SCHEMA = StructType([
    StructField("symbol", StringType()),
    StructField("window_start", TimestampType()),
    StructField("window_end", TimestampType()),
    StructField("open", DoubleType()),
    StructField("high", DoubleType()),
    StructField("low", DoubleType()),
    StructField("close", DoubleType()),
    StructField("volume", DoubleType()),
    StructField("quote_asset_volume", DoubleType()),
    StructField("number_of_trades", LongType()),
    StructField("taker_buy_base_vol", DoubleType()),
    StructField("taker_buy_quote_vol", DoubleType()),
])


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]").appName("test-features-engine")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.memory", "600m")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


# ---------------------------------------------------------------- données synthétiques exactes
# Prix = multiples de 0.25 et quantités = multiples de 0.5 : toutes les sommes sont exactes en binaire,
# on peut donc comparer klines et bougies issues de trades sans tolérance numérique parasite.
def make_trades(symbol="BTCUSDT", minutes=60, skip=()):
    rows, tid = [], 0
    for m in range(minutes):
        if m in skip:
            continue
        for sec, ms in ((5, 0), (25, 500), (50, 250)):
            tid += 1
            price = 100.0 + 0.25 * ((m * 7 + sec) % 13)
            qty = 0.5 * (1 + ((m + sec) % 3)) * (1 + (m // 20))  # le volume grossit : zscore non trivial
            rows.append((
                symbol, tid, price, qty, price * qty, (tid % 2 == 0),
                T0 + timedelta(minutes=m, seconds=sec, milliseconds=ms),
            ))
    return rows


def klines_from_trades(rows, minutes):
    """Construit les klines attendues en Python pur (indépendant de Spark), minutes vides comblées comme Binance."""
    by_min = {}
    for (_sym, tid, price, qty, quote, maker, ts) in rows:
        by_min.setdefault(int((ts - T0).total_seconds() // 60), []).append((ts, tid, price, qty, quote, maker))
    out, prev_close = [], None
    for m in range(minutes):
        start = T0 + timedelta(minutes=m)
        end = start + timedelta(milliseconds=59999)
        if m in by_min:
            tr = sorted(by_min[m], key=lambda x: (x[0], x[1]))
            prices = [t[2] for t in tr]
            o, c = tr[0][2], tr[-1][2]
            vol = sum(t[3] for t in tr)
            qv = sum(t[4] for t in tr)
            tb = sum(t[3] for t in tr if not t[5])
            tbq = sum(t[4] for t in tr if not t[5])
            out.append(("BTCUSDT", start, end, o, max(prices), min(prices), c, vol, qv, len(tr), tb, tbq))
            prev_close = c
        elif prev_close is not None:
            out.append(("BTCUSDT", start, end, prev_close, prev_close, prev_close, prev_close, 0.0, 0.0, 0, 0.0, 0.0))
    return out


def features_by_start(df):
    rows = df.orderBy("window_start").collect()
    return {r["window_start"]: r.asDict() for r in rows}


def assert_same(a, b, columns, tol=1e-9):
    assert set(a) == set(b), "les deux jeux n'ont pas les mêmes fenêtres"
    for ts in a:
        for c in columns:
            va, vb = a[ts][c], b[ts][c]
            if va is None or vb is None:
                assert va is None and vb is None, "%s @ %s : %r != %r" % (c, ts, va, vb)
            else:
                assert math.isclose(va, vb, rel_tol=tol, abs_tol=tol), "%s @ %s : %r != %r" % (c, ts, va, vb)


# ---------------------------------------------------------------- 1) trades -> bougie
def test_trades_to_bars_redonne_la_bonne_bougie(spark):
    t = datetime(2026, 12, 1, 10, 7, 0)
    rows = [
        ("BTCUSDT", 3, 101.0, 2.0, 202.0, False, t + timedelta(seconds=50)),   # dernier : close, acheteur agresseur
        ("BTCUSDT", 1, 100.0, 1.0, 100.0, True, t + timedelta(seconds=5)),     # premier : open, vendeur agresseur
        ("BTCUSDT", 2, 105.0, 0.5, 52.5, False, t + timedelta(seconds=30)),    # plus haut, acheteur agresseur
        ("BTCUSDT", 4, 99.0, 3.0, 297.0, True, t + timedelta(seconds=40)),     # plus bas, vendeur agresseur
        ("BTCUSDT", 5, 110.0, 1.0, 110.0, False, t + timedelta(minutes=1, seconds=2)),  # minute suivante
    ]
    bars = fe.trades_to_bars_1m(spark.createDataFrame(rows, TRADES_SCHEMA))
    assert bars.columns == fe.BAR_COLUMNS
    first = bars.filter(F.col("window_start") == F.lit(t).cast("timestamp")).collect()[0]
    assert (first["open"], first["high"], first["low"], first["close"]) == (100.0, 105.0, 99.0, 101.0)
    assert first["volume"] == 6.5
    assert first["quote_asset_volume"] == 651.5
    assert first["number_of_trades"] == 4
    assert first["taker_buy_base_vol"] == 2.5          # trades 3 et 2 (is_buyer_maker = false)
    assert first["taker_buy_quote_vol"] == 254.5
    assert first["window_end"] - first["window_start"] == timedelta(milliseconds=59999)
    assert bars.count() == 2


def test_schema_identique_aux_klines_silver(spark):
    bars = fe.trades_to_bars_1m(spark.createDataFrame(make_trades(minutes=3), TRADES_SCHEMA))
    expected = {f.name: f.dataType.simpleString() for f in BARS_SCHEMA.fields}
    assert {f.name: f.dataType.simpleString() for f in bars.schema.fields} == expected


# ---------------------------------------------------------------- 2) klines == trades (anti-duplication)
def test_features_identiques_klines_vs_trades(spark):
    minutes, skip = 60, {20, 21, 22, 41}  # minutes sans trade : comblées comme le fait Binance
    rows = make_trades(minutes=minutes, skip=skip)
    klines = spark.createDataFrame(klines_from_trades(rows, minutes), BARS_SCHEMA)
    live = fe.densify_bars_1m(fe.trades_to_bars_1m(spark.createDataFrame(rows, TRADES_SCHEMA)))

    cols = fe.BAR_COLUMNS[3:] + fe.DERIVED_COLUMNS[: len(fe.FEATURE_COLUMNS)] + ["vwap"]
    # Les bougies reconstruites sont identiques aux klines...
    assert_same(features_by_start(klines), features_by_start(live), fe.BAR_COLUMNS[3:])
    # ... et les features aussi, colonne par colonne : une seule définition pour Batch et Speed.
    f_klines = features_by_start(fe.compute_features(klines))
    f_live = features_by_start(fe.compute_features(live))
    assert_same(f_klines, f_live, cols)
    assert len(f_klines) == minutes


# ---------------------------------------------------------------- 3) pas de donnée future
def test_aucune_feature_n_utilise_le_futur(spark):
    minutes, cut = 60, 40
    rows = make_trades(minutes=minutes)
    full = spark.createDataFrame(klines_from_trades(rows, minutes), BARS_SCHEMA)
    cols = fe.FEATURE_COLUMNS + ["vwap", "vwap_deviation"]

    reference = features_by_start(fe.compute_features(full))
    cutoff = T0 + timedelta(minutes=cut)

    # (a) tronquer le futur ne change aucune feature du passé
    truncated = full.filter(F.col("window_start") < F.lit(cutoff).cast("timestamp"))
    got = features_by_start(fe.compute_features(truncated))
    assert_same({k: v for k, v in reference.items() if k < cutoff}, got, cols)

    # (b) saboter violemment les valeurs futures ne change aucune feature du passé
    sabotaged = (
        full.withColumn("close", F.when(F.col("window_start") >= F.lit(cutoff).cast("timestamp"), F.lit(1e6)).otherwise(F.col("close")))
        .withColumn("volume", F.when(F.col("window_start") >= F.lit(cutoff).cast("timestamp"), F.lit(1e9)).otherwise(F.col("volume")))
        .withColumn("number_of_trades", F.when(F.col("window_start") >= F.lit(cutoff).cast("timestamp"), F.lit(10 ** 6)).otherwise(F.col("number_of_trades")))
    )
    got2 = features_by_start(fe.compute_features(sabotaged))
    assert_same({k: v for k, v in reference.items() if k < cutoff}, {k: v for k, v in got2.items() if k < cutoff}, cols)


def test_zscore_exclut_la_barre_courante(spark):
    """Un pic de volume doit sortir en z-score élevé : il ne doit pas être dilué dans sa propre moyenne."""
    rows = []
    for m in range(40):
        vol = 10.0 + (m % 2)  # historique stable : 10, 11, 10, 11...
        start = T0 + timedelta(minutes=m)
        rows.append(("BTCUSDT", start, start + timedelta(milliseconds=59999), 100.0, 100.0, 100.0, 100.0,
                     vol, vol * 100.0, 10, vol / 2, vol * 50.0))
    spike_start = T0 + timedelta(minutes=40)
    rows.append(("BTCUSDT", spike_start, spike_start + timedelta(milliseconds=59999), 100.0, 101.0, 100.0, 101.0,
                 500.0, 50000.0, 200, 450.0, 45000.0))
    out = features_by_start(fe.compute_features(spark.createDataFrame(rows, BARS_SCHEMA)))
    assert out[spike_start]["volume_zscore_30m"] == fe.Z_CAP     # >> 3, borné
    assert out[spike_start]["return_1m"] == pytest.approx(0.01)
    assert out[spike_start]["buy_pressure_ratio"] == pytest.approx(0.9)
    assert out[spike_start]["trade_count_ratio"] == pytest.approx(20.0)  # 200 / 10, borné à RATIO_CAP


# ---------------------------------------------------------------- robustesse
def test_divisions_par_zero_et_debuts_de_serie(spark):
    bars = [
        ("BTCUSDT", T0, T0 + timedelta(milliseconds=59999), 100.0, 100.0, 100.0, 100.0, 0.0, 0.0, 0, 0.0, 0.0),
        ("BTCUSDT", T0 + timedelta(minutes=1), T0 + timedelta(minutes=1, milliseconds=59999),
         100.0, 100.0, 100.0, 100.0, 0.0, 0.0, 0, 0.0, 0.0),
    ]
    out = features_by_start(fe.compute_features(spark.createDataFrame(bars, BARS_SCHEMA)))
    first = out[T0]
    assert first["buy_pressure_ratio"] == 0.5          # volume nul -> neutre, pas de division par zéro
    assert first["vwap"] == 100.0                      # volume nul -> vwap = clôture
    assert first["vwap_deviation"] == 0.0
    assert first["return_1m"] is None and first["return_5m"] is None and first["return_15m"] is None
    assert first["volume_zscore_30m"] is None and first["trade_count_ratio"] is None
    assert first["realized_vol_15m"] is None            # trop peu d'observations
    assert out[T0 + timedelta(minutes=1)]["return_1m"] == 0.0


def test_un_trou_dans_les_donnees_donne_null_et_non_un_decalage(spark):
    """Fenêtres basées sur le temps : sans densify, la clôture d'il y a 5 min est absente -> NULL (pas de lag décalé)."""
    rows = klines_from_trades(make_trades(minutes=30), 30)
    rows = [r for r in rows if not (T0 + timedelta(minutes=10) <= r[1] < T0 + timedelta(minutes=15))]
    out = features_by_start(fe.compute_features(spark.createDataFrame(rows, BARS_SCHEMA)))
    # Trou = minutes 10 à 14. À la minute 17, la référence (minute 12) manque -> NULL, pas un lag décalé de 5 lignes.
    assert out[T0 + timedelta(minutes=17)]["return_5m"] is None
    assert out[T0 + timedelta(minutes=19)]["return_5m"] is None   # référence : minute 14, absente
    assert out[T0 + timedelta(minutes=20)]["return_5m"] is not None  # référence : minute 15, présente


def test_densify_ne_comble_pas_un_trou_geant(spark):
    rows = klines_from_trades(make_trades(minutes=5), 5)
    far = T0 + timedelta(days=30)
    rows.append(("BTCUSDT", far, far + timedelta(milliseconds=59999), 100.0, 100.0, 100.0, 100.0, 1.0, 100.0, 1, 0.5, 50.0))
    dense = fe.densify_bars_1m(spark.createDataFrame(rows, BARS_SCHEMA))
    assert dense.count() == 6                         # le trou de 30 jours (type 'novembre') reste un trou
    assert dense.columns == fe.BAR_COLUMNS


def test_sessions_de_marche_utc(spark):
    expected = {0: "Asie", 7: "Asie", 8: "Europe", 13: "Europe", 14: "US", 21: "US", 22: "Off-hours", 23: "Off-hours"}
    rows = []
    for h in expected:
        start = datetime(2026, 12, 1, h, 0, 0)
        rows.append(("PEPEUSDT", start, start + timedelta(milliseconds=59999), 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1, 0.5, 0.5))
    out = fe.compute_features(spark.createDataFrame(rows, BARS_SCHEMA)).collect()
    for r in out:
        assert r["market_session"] == expected[r["hour_utc"]]
        assert r["category"] == "Memecoin" and r["category_code"] == 2


def test_orderbook_to_1m(spark):
    schema = StructType([
        StructField("symbol", StringType()), StructField("event_time", TimestampType()),
        StructField("spread_bps", DoubleType()), StructField("orderbook_imbalance", DoubleType()),
    ])
    t = datetime(2026, 12, 1, 9, 30, 0)
    rows = [("BTCUSDT", t + timedelta(seconds=10), 1.0, 0.2), ("BTCUSDT", t + timedelta(seconds=40), 3.0, 0.6),
            ("BTCUSDT", t + timedelta(minutes=1, seconds=5), 2.0, -0.4)]
    out = {r["window_start"]: r for r in fe.orderbook_to_1m(spark.createDataFrame(rows, schema)).collect()}
    assert out[t]["avg_spread_bps"] == 2.0
    assert out[t]["avg_orderbook_imbalance"] == pytest.approx(0.4)
    assert out[t]["orderbook_snapshots"] == 2
    assert out[t + timedelta(minutes=1)]["avg_orderbook_imbalance"] == pytest.approx(-0.4)
