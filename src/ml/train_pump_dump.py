"""Entraînement du détecteur de Pump & Dump (Spark MLlib + MLflow).

Pipeline : Imputer -> VectorAssembler -> StandardScaler -> {GBTClassifier | RandomForestClassifier}
Sélection : CrossValidator 3 folds, métrique PR-AUC, sur le TRAIN uniquement. Les folds sont des blocs
chronologiques (foldCol) : pas de mélange aléatoire d'un signal temporel.
Évaluation finale : test chronologique postérieur (jamais vu), en 3 vues : tout / réel seul / synthétique seul.

Métrique principale : PR-AUC (la classe positive est extrêmement rare : l'accuracy et la ROC-AUC sont trompeuses).

Exécution :
  docker exec -e GIT_COMMIT=$(git rev-parse --short HEAD) cs-spark-master /opt/spark/bin/spark-submit \
      --master spark://spark-master:7077 --driver-memory 768m --executor-memory 1g --total-executor-cores 2 \
      /opt/spark-apps/src/ml/train_pump_dump.py
"""
import argparse
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from pyspark.ml import Pipeline  # noqa: E402
from pyspark.ml.classification import GBTClassifier, RandomForestClassifier  # noqa: E402
from pyspark.ml.evaluation import BinaryClassificationEvaluator  # noqa: E402
from pyspark.ml.feature import Imputer, StandardScaler, VectorAssembler  # noqa: E402
from pyspark.ml.functions import vector_to_array  # noqa: E402
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common import features_engine as fe  # noqa: E402
from common import config as cfg  # noqa: E402
from ml import ml_utils  # noqa: E402

TRAINING_SET = cfg.GOLD + "/ml_training_set"
EXPERIMENT = "cryptosentinel-pump-dump"
LABEL = "label_pump_dump"
THRESHOLDS = [0.3, 0.5, 0.7, 0.9]


def load_sets(spark, neg_frac, seed, n_folds):
    """Charge `ml_training_set` et prépare train/test (négatifs sous-échantillonnés sur le train seulement, folds chronologiques)."""
    df = spark.read.format("delta").load(TRAINING_SET)
    for c in fe.FEATURE_COLUMNS:
        df = df.withColumn(c, F.col(c).cast("double"))
    df = df.withColumn("label", F.col(LABEL).cast("double"))

    train = df.filter("split = 'train'")
    # Sous-échantillonnage des négatifs RÉELS du train uniquement (classe majoritaire à 99,99 %).
    # Le test n'est jamais sous-échantillonné : il garde la vraie distribution.
    keep = (F.col("label") == 1.0) | F.col("is_synthetic") | (F.rand(seed) < neg_frac)
    train = train.filter(keep)

    # Poids de classe équilibrés (n / (2 * n_classe)) calculés sur le train sous-échantillonné.
    counts = {r["label"]: r["count"] for r in train.groupBy("label").count().collect()}
    n_pos, n_neg = counts.get(1.0, 0), counts.get(0.0, 0)
    n = float(n_pos + n_neg)
    w_pos, w_neg = n / (2.0 * max(n_pos, 1)), n / (2.0 * max(n_neg, 1))
    train = train.withColumn("weight", F.when(F.col("label") == 1.0, F.lit(w_pos)).otherwise(F.lit(w_neg)))

    # Folds = blocs chronologiques du train (validation toujours postérieure à une partie du train).
    ws = F.col("window_start").cast("long")
    bounds = train.agg(F.min(ws).alias("lo"), F.max(ws).alias("hi")).first()
    span = float(bounds["hi"] - bounds["lo"] + 1)
    train = train.withColumn("fold", F.floor((ws - F.lit(bounds["lo"])) / F.lit(span) * n_folds).cast("int"))

    test = df.filter("split = 'test'")
    info = {"n_train": int(n), "n_train_pos": n_pos, "n_train_neg": n_neg,
            "w_pos": round(w_pos, 3), "w_neg": round(w_neg, 5),
            "n_test": test.count(), "n_test_pos": test.filter("label = 1").count(),
            "n_test_real_pos": test.filter("label = 1 and not is_synthetic").count()}
    return train, test, info


def make_pipeline(clf):
    """Pipeline MLlib : imputation médiane, assemblage, normalisation, puis le classifieur `clf`."""
    imputed = [c + "_imp" for c in fe.FEATURE_COLUMNS]
    return Pipeline(stages=[
        Imputer(inputCols=fe.FEATURE_COLUMNS, outputCols=imputed, strategy="median"),
        VectorAssembler(inputCols=imputed, outputCol="features_raw", handleInvalid="keep"),
        StandardScaler(inputCol="features_raw", outputCol="features", withMean=False, withStd=True),
        clf,
    ])


def evaluate(pred):
    """PR-AUC, ROC-AUC, précision, rappel, F1 à 0.5 + matrice de confusion, sur un DataFrame de prédictions."""
    n_pos = pred.filter("label = 1").count()
    out = {"n": pred.count(), "n_pos": n_pos}
    if n_pos == 0:
        return out
    ev = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction")
    out["pr_auc"] = ev.setMetricName("areaUnderPR").evaluate(pred)
    out["roc_auc"] = ev.setMetricName("areaUnderROC").evaluate(pred)
    c = {(int(r["label"]), int(r["prediction"])): r["count"] for r in pred.groupBy("label", "prediction").count().collect()}
    tp, fp, fn, tn = c.get((1, 1), 0), c.get((0, 1), 0), c.get((1, 0), 0), c.get((0, 0), 0)
    prec = tp / float(tp + fp) if tp + fp else 0.0
    rec = tp / float(tp + fn) if tp + fn else 0.0
    out.update({"tp": tp, "fp": fp, "fn": fn, "tn": tn, "precision": prec, "recall": rec,
                "f1": (2 * prec * rec / (prec + rec)) if prec + rec else 0.0})
    return out


def threshold_table(pred):
    """Précision/rappel à plusieurs seuils de pump_score (aide à choisir le seuil d'alerte du Speed Layer)."""
    p1 = pred.withColumn("p1", vector_to_array("probability")[1])
    rows = {}
    for t in THRESHOLDS:
        tp = p1.filter("label = 1 and p1 >= %f" % t).count()
        fp = p1.filter("label = 0 and p1 >= %f" % t).count()
        fn = p1.filter("label = 1 and p1 < %f" % t).count()
        rows[t] = {"precision": tp / float(tp + fp) if tp + fp else 0.0, "recall": tp / float(tp + fn) if tp + fn else 0.0,
                   "alerts": tp + fp}
    return rows


def rule_baseline(test):
    """Règle simple (z-score > 3 ET pression acheteuse > 0.7) : le modèle doit faire mieux pour se justifier."""
    # Une feature nulle (barre sans volume) = règle non déclenchée : coalesce évite une prédiction NULL.
    rule = F.coalesce((F.col("volume_zscore_30m") > 3) & (F.col("buy_pressure_ratio") > 0.7), F.lit(False))
    p = test.withColumn("prediction", rule.cast("double"))
    c = {(int(r["label"]), int(r["prediction"])): r["count"] for r in p.groupBy("label", "prediction").count().collect()}
    tp, fp, fn = c.get((1, 1), 0), c.get((0, 1), 0), c.get((1, 0), 0)
    prec = tp / float(tp + fp) if tp + fp else 0.0
    rec = tp / float(tp + fn) if tp + fn else 0.0
    return {"precision": prec, "recall": rec, "alerts": tp + fp}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--neg-frac", type=float, default=0.10, help="fraction des négatifs réels gardés dans le train")
    ap.add_argument("--folds", type=int, default=3)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--git-commit", default=None)
    ap.add_argument("--quick", action="store_true", help="grille minimale (test de fumée)")
    args = ap.parse_args()

    t0 = time.time()
    spark = (SparkSession.builder.appName("CryptoSentinel-Train-PumpDump")
             .config("spark.sql.session.timeZone", "UTC")
             # defaultFS=s3a : MLflow qualifie dfs_tmpdir par rapport au FS par défaut ; sans cela "Wrong FS: s3a://..., expected file:///"
             .config("spark.hadoop.fs.defaultFS", cfg.LAKEHOUSE)
             .config("spark.hadoop.fs.s3.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    mlflow = ml_utils.setup_mlflow(EXPERIMENT)
    import mlflow.spark as _mlflow_spark  # noqa: F401  (enregistre mlflow.spark)

    train, test, info = load_sets(spark, args.neg_frac, args.seed, args.folds)
    train = train.cache()
    test = test.cache()
    print("[INFO] jeux de données : %s" % info)
    data_version = ml_utils.delta_version(spark, TRAINING_SET)
    commit = ml_utils.git_commit(args.git_commit)

    gbt = GBTClassifier(labelCol="label", featuresCol="features", weightCol="weight", seed=args.seed)
    rf = RandomForestClassifier(labelCol="label", featuresCol="features", weightCol="weight", seed=args.seed)
    if args.quick:
        grids = {"gbt": ParamGridBuilder().addGrid(gbt.maxDepth, [3]).addGrid(gbt.maxIter, [10]).build(),
                 "random_forest": ParamGridBuilder().addGrid(rf.numTrees, [20]).addGrid(rf.maxDepth, [5]).build()}
    else:
        grids = {"gbt": ParamGridBuilder().addGrid(gbt.maxDepth, [3, 5]).addGrid(gbt.maxIter, [20, 40]).build(),
                 "random_forest": ParamGridBuilder().addGrid(rf.numTrees, [40, 80]).addGrid(rf.maxDepth, [5, 8]).build()}
    estimators = {"gbt": gbt, "random_forest": rf}

    results = {}
    for name, clf in estimators.items():
        print("\n===== %s : validation croisée (%d folds chronologiques) =====" % (name, args.folds))
        t1 = time.time()
        cv = CrossValidator(
            estimator=make_pipeline(clf), estimatorParamMaps=grids[name],
            evaluator=BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderPR"),
            numFolds=args.folds, foldCol="fold", parallelism=1, seed=args.seed)
        cv_model = cv.fit(train)
        best = cv_model.bestModel
        best_clf = best.stages[-1]
        cv_pr = float(max(cv_model.avgMetrics))
        pred = best.transform(test).cache()
        views = {
            "all": evaluate(pred),
            "real": evaluate(pred.filter("not is_synthetic")),
            "synthetic": evaluate(pred.filter("is_synthetic")),
        }
        thr = threshold_table(pred.filter("not is_synthetic"))
        fit_s = time.time() - t1

        with mlflow.start_run(run_name="pump_dump_%s" % name) as run:
            mlflow.set_tags({"model_family": name, "task": "pump_dump_classification", "git_commit": commit})
            params = {"model": name, "git_commit": commit, "neg_frac": args.neg_frac, "folds": args.folds,
                      "seed": args.seed, "features": ",".join(fe.FEATURE_COLUMNS), "training_set_delta_version": data_version,
                      "label_thresholds": "pump>1.5%,z>3,drawdown<-1%,15min"}
            for p, v in best_clf.extractParamMap().items():
                if p.name in ("maxDepth", "maxIter", "numTrees", "stepSize", "maxBins", "subsamplingRate"):
                    params["best_" + p.name] = v
            mlflow.log_params(params)
            mlflow.log_params({"n_" + k: v for k, v in info.items()})
            mlflow.log_metric("cv_pr_auc", cv_pr)
            mlflow.log_metric("fit_seconds", fit_s)
            for view, m in views.items():
                for k, v in m.items():
                    if isinstance(v, (int, float)):
                        mlflow.log_metric("test_%s_%s" % (view, k), float(v))
            # Métrique principale de promotion : PR-AUC sur tout le test (réel + épisodes synthétiques tenus à l'écart).
            mlflow.log_metric("pr_auc", views["all"].get("pr_auc", 0.0))
            for t, m in thr.items():
                mlflow.log_metric("real_precision_at_%s" % t, m["precision"])
                mlflow.log_metric("real_recall_at_%s" % t, m["recall"])
            real = views["real"]
            if "tp" in real:
                ml_utils.log_confusion_matrix(mlflow, real["tn"], real["fp"], real["fn"], real["tp"])
            ml_utils.log_feature_importances(mlflow, fe.FEATURE_COLUMNS, best_clf.featureImportances.toArray())
            # dfs_tmpdir OBLIGATOIRE en cluster : sans lui, Spark écrit les données du modèle dans /tmp du WORKER et seul
            # _SUCCESS arrive dans MLflow (modèle inutilisable). Avec lui, tout passe par MinIO (visible de tous).
            mlflow.spark.log_model(best, "model", dfs_tmpdir=cfg.TMP + "/mlflow_log")
            run_id = run.info.run_id
        results[name] = {"run_id": run_id, "cv_pr_auc": cv_pr, "views": views, "thr": thr, "fit_s": fit_s}
        pred.unpersist()

    base = rule_baseline(test.filter("not is_synthetic"))
    print("\n===== RÉSUMÉ (test chronologique) =====")
    for name, r in results.items():
        v = r["views"]
        print("%-14s cv_PR-AUC=%.3f | test PR-AUC all=%.3f real=%s synth=%s | real: P=%.2f R=%.2f F1=%.2f | %.0fs | run=%s" % (
            name, r["cv_pr_auc"], v["all"].get("pr_auc", float("nan")),
            ("%.3f" % v["real"]["pr_auc"]) if "pr_auc" in v["real"] else "n/a",
            ("%.3f" % v["synthetic"]["pr_auc"]) if "pr_auc" in v["synthetic"] else "n/a",
            v["real"].get("precision", 0), v["real"].get("recall", 0), v["real"].get("f1", 0), r["fit_s"], r["run_id"]))
        print("   seuils (réel) : %s" % {t: (round(m["precision"], 2), round(m["recall"], 2), m["alerts"]) for t, m in r["thr"].items()})
    print("Règle de base (z>3 & buy>0.7) sur test réel : precision=%.3f rappel=%.3f alertes=%d" % (
        base["precision"], base["recall"], base["alerts"]))
    print("[TIME] %.1f s" % (time.time() - t0))
    spark.stop()


if __name__ == "__main__":
    main()
