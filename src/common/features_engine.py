"""Moteur de features CryptoSentinel (module partagé Batch + Speed).

Principe d'anti-duplication Lambda : le Batch Layer et le Speed Layer appellent EXACTEMENT les mêmes
fonctions (`trades_to_bars_1m`, `densify_bars_1m`, `compute_features`). Une seule définition des features,
donc pas de dérive entre les deux couches (cf. scripts/verify_lambda_reconciliation.py).

Toutes les fonctions sont du PySpark pur (DataFrame -> DataFrame), sans SparkSession ni I/O : elles sont
testables en `local[1]` et utilisables telles quelles dans un `foreachBatch` de Structured Streaming.

Règles de conception :
* Aucune feature n'utilise de donnée future : fenêtres bornées à `ts` (barre courante incluse, car la barre
  est close) ou strictement dans le passé.
* Fenêtres BASÉES SUR LE TEMPS (`rangeBetween` en secondes) et non sur le numéro de ligne : une minute
  manquante ou le trou entre l'historique et le live ne décale pas silencieusement les retards.
  Si la donnée d'il y a k minutes n'existe pas, la feature vaut NULL (traitée par l'Imputer en ML).
* Compatible Python 3.8 / PySpark 3.5 (image cryptosentinel-spark:3.5.3).
"""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

# --------------------------------------------------------------------------------------
# Constantes partagées
# --------------------------------------------------------------------------------------
SYMBOLS = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "DOGEUSDT", "PEPEUSDT", "SHIBUSDT"]

SYMBOL_CATEGORY = {
    "BTCUSDT": "Large Cap",
    "ETHUSDT": "Large Cap",
    "SOLUSDT": "Altcoin",
    "XRPUSDT": "Altcoin",
    "DOGEUSDT": "Memecoin",
    "PEPEUSDT": "Memecoin",
    "SHIBUSDT": "Memecoin",
}
CATEGORY_CODE = {"Large Cap": 0, "Altcoin": 1, "Memecoin": 2}

# Sessions de marché en UTC, bornes [début, fin[ (à documenter dans le rapport) :
#   Asie [00h-08h[, Europe [08h-14h[, US [14h-22h[, Off-hours [22h-24h[
MARKET_SESSIONS = [
    ("Asie", 0, 8),
    ("Europe", 8, 14),
    ("US", 14, 22),
    ("Off-hours", 22, 24),
]
SESSION_CODE = {name: i for i, (name, _, _) in enumerate(MARKET_SESSIONS)}

# Schéma exact de silver/historical_klines_1m (hors colonnes techniques ingestion_timestamp/source_system).
BAR_COLUMNS = [
    "symbol", "window_start", "window_end", "open", "high", "low", "close", "volume",
    "quote_asset_volume", "number_of_trades", "taker_buy_base_vol", "taker_buy_quote_vol",
]

# Features envoyées aux modèles ML (toutes issues des bougies : le carnet d'ordres n'a pas d'historique).
FEATURE_COLUMNS = [
    "return_1m", "return_5m", "return_15m",
    "volume_zscore_30m", "trade_count_ratio", "buy_pressure_ratio",
    "realized_vol_15m", "vwap_deviation",
    "hour_utc", "session_code", "category_code",
]

# Colonnes calculées par compute_features (features ML + colonnes descriptives pour Gold/BI).
DERIVED_COLUMNS = FEATURE_COLUMNS + ["vwap", "market_session", "category"]

# Paramètres de fenêtre (en minutes) et garde-fous numériques.
LOOKBACK_MIN = 30          # historique de référence pour z-score et ratio de trades
VOL_WINDOW_MIN = 15        # fenêtre de la volatilité réalisée
MIN_HISTORY_BARS = 10      # nb minimal de barres passées pour calculer un z-score fiable
MIN_VOL_OBS = 5            # nb minimal de rendements pour la volatilité réalisée
Z_CAP = 10.0               # borne du z-score (évite les valeurs infinies après un silence)
RATIO_CAP = 20.0           # borne du ratio de trades
EPS = 1e-12
DEFAULT_MAX_GAP_MIN = 30   # on ne comble que les trous de <= 30 min (jamais le trou historique -> live)


# --------------------------------------------------------------------------------------
# 1) Trades -> bougies 1 minute (schéma identique à silver/historical_klines_1m)
# --------------------------------------------------------------------------------------
def trades_to_bars_1m(df_trades: DataFrame) -> DataFrame:
    """Agrège des trades unitaires (silver/trades) en bougies 1 min au schéma EXACT des klines Binance.

    open/close = premier/dernier prix par `trade_time` (tie-break `trade_id`) via min_by/max_by.
    taker_buy_* = volume dont l'agresseur est acheteur, soit `is_buyer_maker = false` (m=true => vendeur agresseur).
    """
    order_key = F.struct(F.col("trade_time"), F.col("trade_id"))
    window_start = F.timestamp_seconds(F.col("trade_time").cast("long") - (F.col("trade_time").cast("long") % 60))

    return (
        df_trades
        .withColumn("window_start", window_start)
        .groupBy("symbol", "window_start")
        .agg(
            F.min_by("price", order_key).alias("open"),
            F.max("price").alias("high"),
            F.min("price").alias("low"),
            F.max_by("price", order_key).alias("close"),
            F.sum("quantity").alias("volume"),
            F.sum("quote_volume").alias("quote_asset_volume"),
            F.count(F.lit(1)).cast("long").alias("number_of_trades"),
            F.sum(F.when(~F.col("is_buyer_maker"), F.col("quantity")).otherwise(F.lit(0.0))).alias("taker_buy_base_vol"),
            F.sum(F.when(~F.col("is_buyer_maker"), F.col("quote_volume")).otherwise(F.lit(0.0))).alias("taker_buy_quote_vol"),
        )
        .withColumn("window_end", F.expr("window_start + INTERVAL 59999 MILLISECONDS"))
        .select(*BAR_COLUMNS)
    )


def orderbook_to_1m(df_orderbook: DataFrame) -> DataFrame:
    """Agrège le carnet (silver/orderbook) à la minute : spread moyen et déséquilibre moyen.

    Le carnet n'existe qu'en live : ces colonnes enrichissent le Speed Layer, Grafana et une règle d'alerte,
    mais ne sont PAS des features d'entraînement (pas d'historique spot bookTicker sur Binance Vision).
    """
    window_start = F.timestamp_seconds(F.col("event_time").cast("long") - (F.col("event_time").cast("long") % 60))
    return (
        df_orderbook
        .withColumn("window_start", window_start)
        .groupBy("symbol", "window_start")
        .agg(
            F.avg("spread_bps").alias("avg_spread_bps"),
            F.avg("orderbook_imbalance").alias("avg_orderbook_imbalance"),
            F.count(F.lit(1)).cast("long").alias("orderbook_snapshots"),
        )
    )


# --------------------------------------------------------------------------------------
# 2) Comblement des minutes vides (comportement des klines Binance)
# --------------------------------------------------------------------------------------
def densify_bars_1m(df_bars: DataFrame, max_gap_minutes: int = DEFAULT_MAX_GAP_MIN) -> DataFrame:
    """Ajoute les minutes sans trade entre deux bougies d'un même symbole.

    Binance publie une kline même sans trade : open=high=low=close = dernière clôture, volume 0, 0 trade.
    On reproduit ce comportement pour que les bougies issues de trades live soient équivalentes aux klines.
    Seuls les trous de `max_gap_minutes` au plus sont comblés : un long arrêt (ex. novembre) reste un trou.
    Le schéma de sortie est identique à celui d'entrée.
    """
    cols = df_bars.columns
    w = Window.partitionBy("symbol").orderBy("ts")
    base = df_bars.withColumn("ts", F.col("window_start").cast("long")).withColumn("next_ts", F.lead("ts").over(w))

    gap_minutes = (F.col("next_ts") - F.col("ts")) / 60
    fillable = (gap_minutes > 1) & (gap_minutes <= max_gap_minutes + 1)
    fill_ts = F.explode(
        F.sequence(F.col("ts") + 60, F.greatest(F.col("next_ts") - 60, F.col("ts") + 60), F.lit(60))
    )

    synthetic = (
        base.filter(fillable)
        .select(
            F.col("symbol"),
            fill_ts.alias("ts"),
            F.col("close").alias("_prev_close"),
        )
        .withColumn("window_start", F.timestamp_seconds(F.col("ts")))
        .withColumn("window_end", F.expr("window_start + INTERVAL 59999 MILLISECONDS"))
        .withColumn("open", F.col("_prev_close"))
        .withColumn("high", F.col("_prev_close"))
        .withColumn("low", F.col("_prev_close"))
        .withColumn("close", F.col("_prev_close"))
        .withColumn("volume", F.lit(0.0))
        .withColumn("quote_asset_volume", F.lit(0.0))
        .withColumn("number_of_trades", F.lit(0).cast("long"))
        .withColumn("taker_buy_base_vol", F.lit(0.0))
        .withColumn("taker_buy_quote_vol", F.lit(0.0))
    )
    # Colonnes additionnelles éventuelles (ex. avg_spread_bps) : NULL sur les minutes synthétiques.
    for extra in [c for c in cols if c not in synthetic.columns]:
        dtype = dict(df_bars.dtypes)[extra]
        synthetic = synthetic.withColumn(extra, F.lit(None).cast(dtype))

    return base.select(*cols).unionByName(synthetic.select(*cols))


# --------------------------------------------------------------------------------------
# 3) Features (identiques en Batch et en Speed)
# --------------------------------------------------------------------------------------
def _map_from_dict(col, mapping: dict, default=None):
    """Colonne Spark équivalente à un dict clé -> valeur (CASE WHEN), `default` si aucune clé ne correspond."""
    expr = None
    for key, value in mapping.items():
        cond = col == F.lit(key)
        expr = F.when(cond, F.lit(value)) if expr is None else expr.when(cond, F.lit(value))
    return expr.otherwise(F.lit(default)) if default is not None else expr


def compute_features(df_bars: DataFrame, series_col: str = "symbol") -> DataFrame:
    """Calcule les features à partir des bougies 1 min (klines Silver OU bougies issues de trades).

    Entrée : colonnes de BAR_COLUMNS (les colonnes supplémentaires sont conservées).
    Sortie : entrée + DERIVED_COLUMNS. Aucune donnée future n'est utilisée.
    `series_col` : colonne qui identifie une série temporelle indépendante (par défaut le symbole).
    Les épisodes synthétiques utilisent un identifiant d'épisode pour ne jamais se mélanger aux séries réelles.
    """
    df = df_bars.withColumn("ts", F.col("window_start").cast("long"))
    w = Window.partitionBy(series_col).orderBy("ts")

    def lag_close(minutes: int):
        # Clôture exacte d'il y a `minutes` minutes (NULL si cette bougie n'existe pas).
        """Clôture exacte d'il y a `minutes` minutes (NULL si cette bougie n'existe pas)."""
        return F.first("close").over(w.rangeBetween(-minutes * 60, -minutes * 60))

    prev30 = w.rangeBetween(-LOOKBACK_MIN * 60, -60)      # 30 bougies strictement précédentes
    vol_win = w.rangeBetween(-(VOL_WINDOW_MIN - 1) * 60, 0)  # 15 dernières bougies, courante incluse

    df = (
        df.withColumn("_close_l1", lag_close(1))
        .withColumn("_close_l5", lag_close(5))
        .withColumn("_close_l15", lag_close(15))
        .withColumn("_n_prev", F.count("volume").over(prev30))
        .withColumn("_vol_mean", F.avg("volume").over(prev30))
        .withColumn("_vol_std", F.stddev_samp("volume").over(prev30))
        .withColumn("_trd_mean", F.avg("number_of_trades").over(prev30))
    )

    def simple_return(lag_col):
        """Rendement close / close_passée - 1 ; NULL si la clôture passée est absente ou nulle."""
        return F.when(F.col(lag_col) > 0, F.col("close") / F.col(lag_col) - 1.0)

    df = (
        df.withColumn("return_1m", simple_return("_close_l1"))
        .withColumn("return_5m", simple_return("_close_l5"))
        .withColumn("return_15m", simple_return("_close_l15"))
    )

    # z-score du volume vs les 30 bougies PRÉCÉDENTES (courante exclue). Borné à +/- Z_CAP.
    raw_z = F.when(
        F.col("_vol_std") > EPS, (F.col("volume") - F.col("_vol_mean")) / F.col("_vol_std")
    ).otherwise(F.when(F.col("volume") > F.col("_vol_mean"), F.lit(Z_CAP)).otherwise(F.lit(0.0)))
    zscore = F.when(F.col("_n_prev") >= MIN_HISTORY_BARS, F.least(F.greatest(raw_z, F.lit(-Z_CAP)), F.lit(Z_CAP)))

    # Ratio du nombre de trades vs la moyenne des 30 bougies précédentes.
    raw_ratio = F.when(
        F.col("_trd_mean") > 0, F.col("number_of_trades") / F.col("_trd_mean")
    ).otherwise(F.when(F.col("number_of_trades") > 0, F.lit(RATIO_CAP)).otherwise(F.lit(1.0)))
    trade_ratio = F.when(F.col("_n_prev") >= MIN_HISTORY_BARS, F.least(raw_ratio, F.lit(RATIO_CAP)))

    df = (
        df.withColumn("volume_zscore_30m", zscore)
        .withColumn("trade_count_ratio", trade_ratio)
        # Pression acheteuse : part du volume dont l'agresseur est acheteur (0.5 = neutre si volume nul).
        .withColumn(
            "buy_pressure_ratio",
            F.when(F.col("volume") > 0, F.col("taker_buy_base_vol") / F.col("volume")).otherwise(F.lit(0.5)),
        )
        # VWAP de la bougie ; vwap_deviation = écart relatif de la clôture (feature sans échelle, comparable BTC/PEPE).
        .withColumn(
            "vwap",
            F.when(F.col("volume") > 0, F.col("quote_asset_volume") / F.col("volume")).otherwise(F.col("close")),
        )
        .withColumn("vwap_deviation", F.when(F.col("vwap") > 0, F.col("close") / F.col("vwap") - 1.0))
        # Volatilité réalisée : écart-type des rendements 1 min sur 15 min (>= MIN_VOL_OBS observations).
        .withColumn(
            "realized_vol_15m",
            F.when(F.count("return_1m").over(vol_win) >= MIN_VOL_OBS, F.stddev_samp("return_1m").over(vol_win)),
        )
        # Calendrier en arithmétique UTC pure (indépendant de spark.sql.session.timeZone).
        .withColumn("hour_utc", ((F.col("ts") % 86400) / 3600).cast("int"))
    )

    session_expr = None
    for name, start, end in MARKET_SESSIONS:
        cond = (F.col("hour_utc") >= start) & (F.col("hour_utc") < end)
        session_expr = F.when(cond, F.lit(name)) if session_expr is None else session_expr.when(cond, F.lit(name))
    df = df.withColumn("market_session", session_expr.otherwise(F.lit("Off-hours")))
    df = df.withColumn("session_code", _map_from_dict(F.col("market_session"), SESSION_CODE, default=-1).cast("int"))
    df = df.withColumn("category", _map_from_dict(F.col("symbol"), SYMBOL_CATEGORY, default="Altcoin"))
    df = df.withColumn("category_code", _map_from_dict(F.col("category"), CATEGORY_CODE, default=1).cast("int"))

    helpers = ["ts", "_close_l1", "_close_l5", "_close_l15", "_n_prev", "_vol_mean", "_vol_std", "_trd_mean"]
    return df.drop(*helpers)
