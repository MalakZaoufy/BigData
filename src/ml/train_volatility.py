"""Entraînement du prédicteur de volatilité à 5 min (Spark MLlib + MLflow, expérience cryptosentinel-volatility).

Cible : target_future_vol_5m = écart-type des 5 prochains rendements 1 min (le futur ne sert qu'à la cible).
Modèles : GBTRegressor vs RandomForestRegressor, LinearRegression en baseline ; en plus une baseline « naïve »
(persistance : realized_vol_15m) pour vérifier que le ML bat la simple extrapolation du passé.
Données : lignes RÉELLES uniquement (les épisodes synthétiques servent le classifieur, pas la volatilité).
Split : celui de ml_training_set (train avant la coupure, test après). Métriques : RMSE (principale), MAE, R2.

Exécution :
  docker exec -e GIT_COMMIT=$(git rev-parse --short HEAD) cs-spark-master /opt/spark/bin/spark-submit \
      --master spark://spark-master:7077 --driver-memory 768m --executor-memory 1g --total-executor-cores 2 \
      /opt/spark-apps/src/ml/train_volatility.py
"""
import argparse
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from pyspark.ml import Pipeline  # noqa: E402
from pyspark.ml.evaluation import RegressionEvaluator  # noqa: E402
from pyspark.ml.feature import Imputer, StandardScaler, VectorAssembler  # noqa: E402
from pyspark.ml.regression import GBTRegressor, LinearRegression, RandomForestRegressor  # noqa: E402
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common import features_engine as fe  # noqa: E402
from common import config as cfg  # noqa: E402
from ml import ml_utils  # noqa: E402

TRAINING_SET = cfg.GOLD + "/ml_training_set"
EXPERIMENT = "cryptosentinel-volatility"
TARGET = "target_future_vol_5m"


def metrics(pred, col="prediction"):
    """RMSE, MAE et R² d'une prédiction de volatilité."""
    out = {}
    for m in ("rmse", "mae", "r2"):
        out[m] = RegressionEvaluator(labelCol=TARGET, predictionCol=col, metricName=m).evaluate(pred)
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--train-frac", type=float, default=0.25, help="fraction du train réel utilisée (RAM : 735 k lignes)")
    ap.add_argument("--folds", type=int, default=3)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--git-commit", default=None)
    ap.add_argument("--quick", action="store_true")
    args = ap.parse_args()

    t0 = time.time()
    spark = (SparkSession.builder.appName("CryptoSentinel-Train-Volatility")
             .config("spark.sql.session.timeZone", "UTC")
             # defaultFS=s3a : MLflow qualifie dfs_tmpdir par rapport au FS par défaut ; sans cela "Wrong FS: s3a://..., expected file:///"
             .config("spark.hadoop.fs.defaultFS", cfg.LAKEHOUSE)
             .config("spark.hadoop.fs.s3.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    mlflow = ml_utils.setup_mlflow(EXPERIMENT)
    import mlflow.spark as _mlflow_spark  # noqa: F401  (enregistre mlflow.spark)

    df = spark.read.format("delta").load(TRAINING_SET).filter("not is_synthetic and %s is not null" % TARGET)
    for c in fe.FEATURE_COLUMNS + [TARGET]:
        df = df.withColumn(c, F.col(c).cast("double"))
    ws = F.col("window_start").cast("long")
    train = df.filter("split = 'train'").filter(F.rand(args.seed) < args.train_frac)
    test = df.filter("split = 'test'")
    bounds = train.agg(F.min(ws).alias("lo"), F.max(ws).alias("hi")).first()
    span = float(bounds["hi"] - bounds["lo"] + 1)
    train = train.withColumn("fold", F.floor((ws - F.lit(bounds["lo"])) / F.lit(span) * args.folds).cast("int")).cache()
    test = test.cache()
    info = {"n_train": train.count(), "n_test": test.count()}
    print("[INFO] %s" % info)
    commit = ml_utils.git_commit(args.git_commit)
    data_version = ml_utils.delta_version(spark, TRAINING_SET)

    def pipe(est):
        """Pipeline de régression : imputation médiane, assemblage, normalisation, puis l'estimateur `est`."""
        imp = [c + "_imp" for c in fe.FEATURE_COLUMNS]
        return Pipeline(stages=[
            Imputer(inputCols=fe.FEATURE_COLUMNS, outputCols=imp, strategy="median"),
            VectorAssembler(inputCols=imp, outputCol="features_raw", handleInvalid="keep"),
            StandardScaler(inputCol="features_raw", outputCol="features", withMean=False, withStd=True),
            est])

    lr = LinearRegression(labelCol=TARGET, featuresCol="features")
    gbt = GBTRegressor(labelCol=TARGET, featuresCol="features", seed=args.seed)
    rf = RandomForestRegressor(labelCol=TARGET, featuresCol="features", seed=args.seed)
    if args.quick:
        grids = {"linear_baseline": ParamGridBuilder().addGrid(lr.regParam, [0.0]).build(),
                 "gbt": ParamGridBuilder().addGrid(gbt.maxDepth, [3]).addGrid(gbt.maxIter, [10]).build(),
                 "random_forest": ParamGridBuilder().addGrid(rf.numTrees, [20]).addGrid(rf.maxDepth, [5]).build()}
    else:
        grids = {"linear_baseline": ParamGridBuilder().addGrid(lr.regParam, [0.0, 0.01]).build(),
                 "gbt": ParamGridBuilder().addGrid(gbt.maxDepth, [3, 5]).addGrid(gbt.maxIter, [20, 40]).build(),
                 "random_forest": ParamGridBuilder().addGrid(rf.numTrees, [40, 80]).addGrid(rf.maxDepth, [5, 8]).build()}
    ests = {"linear_baseline": lr, "gbt": gbt, "random_forest": rf}

    # Baseline naïve : la volatilité des 15 dernières minutes prolongée telle quelle.
    naive = test.filter("realized_vol_15m is not null").withColumn("naive_pred", F.col("realized_vol_15m")) \
        if "realized_vol_15m" in test.columns else None
    naive_m = None
    if naive is not None:
        naive_m = metrics(naive, "naive_pred")
    results = {}
    for name, est in ests.items():
        t1 = time.time()
        cv = CrossValidator(estimator=pipe(est), estimatorParamMaps=grids[name],
                            evaluator=RegressionEvaluator(labelCol=TARGET, metricName="rmse"),
                            numFolds=args.folds, foldCol="fold", parallelism=1, seed=args.seed)
        model = cv.fit(train)
        best = model.bestModel
        pred = best.transform(test)
        m = metrics(pred)
        by_cat = {r["category"]: r["rmse"] for r in pred.withColumn("e2", (F.col(TARGET) - F.col("prediction")) ** 2)
                  .groupBy("category").agg(F.sqrt(F.avg("e2")).alias("rmse")).collect()}
        with mlflow.start_run(run_name="volatility_%s" % name) as run:
            mlflow.set_tags({"model_family": name, "task": "volatility_regression", "git_commit": commit})
            p = {"model": name, "git_commit": commit, "folds": args.folds, "seed": args.seed, "train_frac": args.train_frac,
                 "features": ",".join(fe.FEATURE_COLUMNS), "training_set_delta_version": data_version}
            for k, v in best.stages[-1].extractParamMap().items():
                if k.name in ("maxDepth", "maxIter", "numTrees", "regParam", "stepSize"):
                    p["best_" + k.name] = v
            mlflow.log_params(p)
            mlflow.log_params({"n_" + k: v for k, v in info.items()})
            mlflow.log_metric("cv_rmse", float(min(model.avgMetrics)))
            for k, v in m.items():
                mlflow.log_metric("test_" + k, float(v))
            mlflow.log_metric("rmse", float(m["rmse"]))  # métrique de promotion (plus bas = mieux)
            for c, v in by_cat.items():
                mlflow.log_metric("test_rmse_" + c.replace(" ", "_"), float(v))
            if naive_m:
                mlflow.log_metric("naive_persistence_rmse", float(naive_m["rmse"]))
            last = best.stages[-1]
            if hasattr(last, "featureImportances"):
                ml_utils.log_feature_importances(mlflow, fe.FEATURE_COLUMNS, last.featureImportances.toArray(),
                                                 name="feature_importances_vol.png")
            # dfs_tmpdir OBLIGATOIRE en cluster : sans lui, Spark écrit les données du modèle dans /tmp du WORKER et seul
            # _SUCCESS arrive dans MLflow (modèle inutilisable). Avec lui, tout passe par MinIO (visible de tous).
            mlflow.spark.log_model(best, "model", dfs_tmpdir=cfg.TMP + "/mlflow_log")
            rid = run.info.run_id
        results[name] = (m, rid, time.time() - t1, by_cat)

    print("\n===== RÉSUMÉ VOLATILITÉ (test chronologique, données réelles) =====")
    if naive_m:
        print("%-16s RMSE=%.6f MAE=%.6f R2=%.3f" % ("naïve (vol 15m)", naive_m["rmse"], naive_m["mae"], naive_m["r2"]))
    for name, (m, rid, secs, by_cat) in results.items():
        print("%-16s RMSE=%.6f MAE=%.6f R2=%.3f | %.0fs | run=%s | par catégorie=%s" % (
            name, m["rmse"], m["mae"], m["r2"], secs, rid, {k: round(v, 6) for k, v in by_cat.items()}))
    print("[TIME] %.1f s" % (time.time() - t0))
    spark.stop()


if __name__ == "__main__":
    main()
