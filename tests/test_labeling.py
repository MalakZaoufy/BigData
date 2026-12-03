"""Tests du labeling : le futur sert UNIQUEMENT au label, jamais aux features."""
import os
import sys
from datetime import datetime, timedelta

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common import features_engine as fe  # noqa: E402
from ml import labeling  # noqa: E402
from test_features_engine import BARS_SCHEMA, T0  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]").appName("test-labeling")
        .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false").config("spark.driver.memory", "600m").getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def series(dump=True, pump_minute=45):
    """60 min plates, puis pump (+4 % en 5 min, volume x40), puis dump (-4 %) ou plateau."""
    rows, price = [], 100.0
    for m in range(80):
        vol, trades = 10.0 + (m % 2), 10
        if pump_minute <= m < pump_minute + 5:
            price *= 1.0081                       # ~ +4 % cumulé sur 5 bougies
            # le volume monte progressivement et culmine à la dernière bougie du pump (comme un vrai pump)
            vol, trades = (400.0, 300) if m == pump_minute + 4 else (14.0, 14)
        elif dump and pump_minute + 5 <= m < pump_minute + 10:
            price *= 0.992                        # ~ -4 % cumulé
            vol, trades = 150.0, 120
        start = T0 + timedelta(minutes=m)
        rows.append(("PEPEUSDT", start, start + timedelta(milliseconds=59999), price, price, price, price,
                     vol, vol * price, trades, vol * 0.8, vol * 0.8 * price))
    return rows


def labeled(spark, rows, **kw):
    feats = fe.compute_features(spark.createDataFrame(rows, BARS_SCHEMA))
    return labeling.add_labels(feats, **kw)


def test_label_positif_sur_pump_suivi_de_dump(spark):
    out = {r["window_start"]: r for r in labeled(spark, series(dump=True)).collect()}
    pump_end = T0 + timedelta(minutes=49)          # fin du pump : +4 % sur 5 min, z-score énorme
    assert out[pump_end]["return_5m"] > 0.03
    assert out[pump_end]["label_pump_dump"] == 1
    assert out[pump_end]["future_drawdown_15m"] < -0.01
    assert out[T0 + timedelta(minutes=20)]["label_pump_dump"] == 0   # période calme


def test_pas_de_label_sans_dump(spark):
    out = {r["window_start"]: r for r in labeled(spark, series(dump=False)).collect()}
    assert out[T0 + timedelta(minutes=49)]["label_pump_dump"] == 0   # pump sans repli : pas un P&D


def test_le_futur_change_le_label_mais_jamais_les_features(spark):
    a = {r["window_start"]: r for r in labeled(spark, series(dump=True)).collect()}
    b = {r["window_start"]: r for r in labeled(spark, series(dump=False)).collect()}
    t = T0 + timedelta(minutes=49)
    assert a[t]["label_pump_dump"] != b[t]["label_pump_dump"]        # le futur diffère -> le label diffère
    for c in fe.FEATURE_COLUMNS + ["vwap", "vwap_deviation"]:
        assert a[t][c] == b[t][c], "la feature %s dépend du futur !" % c


def test_cible_de_volatilite_future(spark):
    rows = []
    price = 100.0
    # rendements 1 min alternés +1 % / -1 % : écart-type connu et strictement positif
    for m in range(30):
        price *= 1.01 if m % 2 == 0 else 0.99
        start = T0 + timedelta(minutes=m)
        rows.append(("BTCUSDT", start, start + timedelta(milliseconds=59999), price, price, price, price,
                     1.0, price, 1, 0.5, 0.5 * price))
    out = {r["window_start"]: r for r in labeled(spark, rows).collect()}
    assert out[T0 + timedelta(minutes=10)]["target_future_vol_5m"] > 0.005
    assert out[T0 + timedelta(minutes=29)]["target_future_vol_5m"] is None   # pas de futur disponible
    assert out[T0 + timedelta(minutes=29)]["label_valid"] is False
