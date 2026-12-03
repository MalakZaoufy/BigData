"""Labels et cibles ML : SEUL endroit du projet où le futur est autorisé.

* label_pump_dump = (return_5m > pump_return) ET (volume_zscore_30m > zscore) ET repli de la clôture
  < drawdown dans les `horizon_min` minutes SUIVANTES (le pump est suivi d'un dump).
* target_future_vol_5m = écart-type des 5 prochains return_1m (cible de la régression de volatilité).

Les features (common.features_engine) n'utilisent jamais ces colonnes : le futur sert uniquement à étiqueter.
Seuils paramétrables : voir `scripts` / prepare_training_data.py (calibrés sur les données réelles).
"""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

# Seuils calibrés sur 3 mois de données réelles (cf. docs/m2_progress.md, étape 4) :
# les seuils « de manuel » (+3 % / z>3 / -2 %) ne donnent que 4 épisodes sur 927 k fenêtres.
DEFAULT_PUMP_RETURN = 0.015
DEFAULT_ZSCORE = 3.0
DEFAULT_DRAWDOWN = -0.01
DEFAULT_HORIZON_MIN = 15
MIN_FUTURE_BARS = 10          # un label n'est valide que si >= 10 des 15 bougies suivantes existent
VOL_TARGET_HORIZON_MIN = 5
MIN_FUTURE_RETURNS = 4        # nb minimal de rendements futurs pour la cible de volatilité


def add_labels(
    df: DataFrame,
    series_col: str = "symbol",
    pump_return: float = DEFAULT_PUMP_RETURN,
    zscore: float = DEFAULT_ZSCORE,
    drawdown: float = DEFAULT_DRAWDOWN,
    horizon_min: int = DEFAULT_HORIZON_MIN,
) -> DataFrame:
    """Ajoute label_pump_dump, label_valid, future_drawdown_15m et target_future_vol_5m.

    Entrée : sortie de compute_features (colonnes close, return_1m, return_5m, volume_zscore_30m).
    """
    ts = F.col("window_start").cast("long")
    w = Window.partitionBy(series_col).orderBy(ts)
    future = w.rangeBetween(60, horizon_min * 60)             # bougies t+1 .. t+horizon
    next5 = w.rangeBetween(60, VOL_TARGET_HORIZON_MIN * 60)   # bougies t+1 .. t+5

    out = (
        df.withColumn("_fut_min_close", F.min("close").over(future))
        .withColumn("_fut_n", F.count("close").over(future))
        .withColumn("future_drawdown_15m", F.col("_fut_min_close") / F.col("close") - 1.0)
        .withColumn("_fvol_n", F.count("return_1m").over(next5))
        .withColumn(
            "target_future_vol_5m",
            F.when(F.col("_fvol_n") >= MIN_FUTURE_RETURNS, F.stddev_samp("return_1m").over(next5)),
        )
        .withColumn("label_valid", F.col("_fut_n") >= MIN_FUTURE_BARS)
        .withColumn(
            "label_pump_dump",
            (
                (F.col("return_5m") > pump_return)
                & (F.col("volume_zscore_30m") > zscore)
                & (F.col("future_drawdown_15m") < drawdown)
            ).cast("int"),
        )
        .na.fill({"label_pump_dump": 0})
    )
    return out.drop("_fut_min_close", "_fut_n", "_fvol_n")
