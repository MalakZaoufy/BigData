"""Surveillance du pipeline M2 : mesure, classe (OK / WARN / CRIT) et enregistre l'état de santé dans Postgres.

Contrôles (chaque ligne est écrite dans serving.monitoring_metrics ; la vue serving.monitoring_latest donne le dernier état) :
  data_freshness_min      retard de la dernière fenêtre par symbole (serving.latest_windows)
  alert_delay_p95_s       délai création de l'alerte - début de la minute concernée, sur 24 h (serving.realtime_alerts)
  alerts_24h, red_alerts_24h   volumes d'alertes (information)
  batch_watermark_lag_h   retard du dernier run batch (Delta _batch_watermark)
  speed_duplicates        doublons (symbol, window_start) dans gold_speed_windows
  symbols_covered_30m     symboles vus dans les 30 dernières minutes
  max_null_rate           part maximale de valeurs nulles parmi les features récentes
  feature_psi             dérive de chaque feature (PSI) entre le train réel et les fenêtres récentes
  model_production_age_days    ancienneté des modèles Production (MLflow)
Les seuils sont des valeurs de départ à ajuster (options --*-warn / --*-crit) ; les repères de latence partent des 31 à 63 s mesurés.

  docker exec cs-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
      --driver-memory 768m --executor-memory 1g --total-executor-cores 2 /opt/spark-apps/src/observability/monitor_pipeline.py
"""
import argparse
import os
import sys
import time
from datetime import datetime, timedelta

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from pyspark.ml.feature import Bucketizer  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType, TimestampType  # noqa: E402

from common import config as cfg  # noqa: E402
from common import features_engine as fe  # noqa: E402
from common.jdbc_utils import execute_ddl  # noqa: E402
from observability import checks as ck  # noqa: E402

CONT_FEATURES = [c for c in fe.FEATURE_COLUMNS if c not in ("hour_utc", "session_code", "category_code")]
MODELS = ["cryptosentinel_pump_dump", "cryptosentinel_volatility"]
DDL = [
    "CREATE SCHEMA IF NOT EXISTS serving",
    "CREATE TABLE IF NOT EXISTS serving.monitoring_metrics (ts timestamp NOT NULL, check_name text NOT NULL, scope text NOT NULL DEFAULT '', "
    "value double precision, status text NOT NULL, warn_threshold double precision, crit_threshold double precision, detail text)",
    "CREATE INDEX IF NOT EXISTS ix_monitoring_metrics ON serving.monitoring_metrics (check_name, scope, ts DESC)",
    "CREATE TABLE IF NOT EXISTS serving.monitoring_reference (feature text NOT NULL, bin_idx int NOT NULL, hi double precision, "
    "expected_pct double precision NOT NULL, built_at timestamp NOT NULL, PRIMARY KEY (feature, bin_idx))",
    "CREATE OR REPLACE VIEW serving.monitoring_latest AS SELECT DISTINCT ON (check_name, scope) ts, check_name, scope, value, status, "
    "warn_threshold, crit_threshold, detail FROM serving.monitoring_metrics ORDER BY check_name, scope, ts DESC",
]
SCHEMA = StructType([StructField("ts", TimestampType()), StructField("check_name", StringType()), StructField("scope", StringType()),
                     StructField("value", DoubleType()), StructField("status", StringType()), StructField("warn_threshold", DoubleType()),
                     StructField("crit_threshold", DoubleType()), StructField("detail", StringType())])


class Monitor:
    """Exécute les contrôles et accumule leurs résultats."""

    def __init__(self, spark, args):
        self.spark, self.a, self.rows = spark, args, []
        self.props = cfg.jdbc_props(required=True)

    def add(self, name, scope, value, warn, crit, higher=True, detail="", status=None):
        """Enregistre une mesure ; le statut est calculé depuis les seuils sauf s'il est imposé."""
        st = status or ck.classify(value, warn, crit, higher)
        self.rows.append((name, scope, None if value is None else float(value), st, float(warn), float(crit), detail))

    def pg(self, query):
        """Résultat d'une requête Postgres sous forme de lignes Spark (petites tables seulement)."""
        return self.spark.read.jdbc(self.a.jdbc_url, "(%s) q" % query, properties=self.props).collect()

    def speed_recent(self):
        """Fenêtres du Speed Layer sur la période d'observation (Delta), ou None si la table n'existe pas."""
        path = self.a.gold + "/gold_speed_windows"
        try:
            df = self.spark.read.format("delta").load(path)
        except Exception:
            return None
        lo = datetime.utcnow() - timedelta(hours=self.a.lookback_hours)
        return df.filter(F.col("window_start") >= F.lit(lo))

    # ---- contrôles
    def freshness(self):
        """Retard de la dernière fenêtre servie, par symbole attendu."""
        lag = {r["symbol"]: r["lag_min"] for r in self.pg(
            "select symbol, (extract(epoch from ((now() at time zone 'utc') - max(window_start))) / 60.0)::float8 as lag_min "
            "from serving.latest_windows group by symbol")}
        for sym in fe.SYMBOLS:
            self.add("data_freshness_min", sym, lag.get(sym), self.a.fresh_warn, self.a.fresh_crit,
                     detail="" if sym in lag else "symbole absent de serving.latest_windows")

    def alerts(self):
        """Délai de détection et volumes d'alertes sur 24 h."""
        d = "extract(epoch from (created_at - window_start))"
        r = self.pg(
            "select count(*)::float8 as n, (count(*) filter (where risk_level = 'Rouge'))::float8 as red, "
            "(count(*) filter (where %(d)s <= %(cap)d))::float8 as live, "
            "(percentile_cont(0.5) within group (order by %(d)s) filter (where %(d)s <= %(cap)d))::float8 as p50, "
            "(percentile_cont(0.95) within group (order by %(d)s) filter (where %(d)s <= %(cap)d))::float8 as p95 "
            "from serving.realtime_alerts where created_at >= (now() at time zone 'utc') - interval '24 hours'" % {"d": d, "cap": self.a.live_delay_max})[0]
        n, live = r["n"] or 0, r["live"] or 0
        self.add("alerts_24h", "", n, 0, 0, status=ck.OK, detail="information")
        self.add("red_alerts_24h", "", r["red"] or 0, 0, 0, status=ck.OK, detail="information")
        # Les alertes rejouées au démarrage du job (warm-up Kafka) naissent bien après leur minute : on ne mesure que le régime direct.
        self.add("alert_delay_p95_s", "", r["p95"] if live else None, self.a.delay_warn, self.a.delay_crit,
                 detail=("p50=%.0f s sur %d alertes en direct ; %d rejouées ou tardives (> %d s) exclues ; délai depuis le début de la minute"
                         % (r["p50"], live, n - live, self.a.live_delay_max)) if live else "aucune alerte en direct sur 24 h")

    def batch_lag(self):
        """Retard du dernier run batch (watermark)."""
        try:
            wm = self.spark.read.format("delta").load(self.a.gold + "/_batch_watermark").agg(F.max("watermark_ts")).first()[0]
        except Exception:
            wm = None
        lag = (datetime.utcnow() - wm).total_seconds() / 3600.0 if wm else None
        self.add("batch_watermark_lag_h", "", lag, self.a.batch_warn, self.a.batch_crit, detail="watermark=%s" % wm)

    def quality(self, recent):
        """Doublons, couverture des symboles et taux de nuls sur les fenêtres récentes."""
        if recent is None:
            for name in ("speed_duplicates", "symbols_covered_30m", "max_null_rate"):
                self.add(name, "", None, 0, 0, detail="gold_speed_windows introuvable")
            return
        recent = recent.cache()
        try:
            n = recent.count()
            dups = recent.groupBy("symbol", "window_start").count().filter("count > 1").count()
            cov_lo = datetime.utcnow() - timedelta(minutes=30)
            covered = recent.filter(F.col("window_start") >= F.lit(cov_lo)).select("symbol").distinct().count()
            nulls = recent.agg(*[F.avg(F.col(c).isNull().cast("double")).alias(c) for c in CONT_FEATURES]).first().asDict() if n else {}
        finally:
            recent.unpersist()
        self.add("speed_rows_lookback", "", n, 0, 0, status=ck.OK, detail="information : fenêtres sur %d h" % self.a.lookback_hours)
        self.add("speed_duplicates", "", dups, 1, 1, detail="clé (symbol, window_start)")
        self.add("symbols_covered_30m", "", covered, len(fe.SYMBOLS), self.a.cover_crit, higher=False, detail="sur %d attendus" % len(fe.SYMBOLS))
        worst_col = max(nulls, key=lambda c: nulls[c] or 0.0) if nulls else None
        self.add("max_null_rate", "", nulls[worst_col] if worst_col else None, self.a.null_warn, self.a.null_crit,
                 detail="feature la plus touchée : %s" % worst_col if worst_col else "aucune donnée récente")

    def build_reference(self):
        """Distribution de référence : features continues du train RÉEL (hors synthétique), 10 classes par quantiles."""
        df = (self.spark.read.format("delta").load(self.a.gold + "/ml_training_set").filter("split = 'train' and not is_synthetic")
              .sample(False, self.a.reference_fraction, seed=42))
        rows, now = [], datetime.utcnow()
        for feat in CONT_FEATURES:
            col = df.select(F.col(feat).cast("double").alias(feat)).filter(F.col(feat).isNotNull()).cache()
            qs = col.approxQuantile(feat, [i / 10.0 for i in range(1, 10)], 0.01)
            splits = ck.make_splits(qs)
            counts = self.bucket_counts(col, feat, splits)
            for i, p in enumerate(ck.proportions(counts)):
                rows.append((feat, i, None if i == len(splits) - 2 else splits[i + 1], p, now))
            col.unpersist()
        sch = StructType([StructField("feature", StringType()), StructField("bin_idx", IntegerType()), StructField("hi", DoubleType()),
                          StructField("expected_pct", DoubleType()), StructField("built_at", TimestampType())])
        (self.spark.createDataFrame(rows, sch).write.mode("overwrite").option("truncate", "true")
         .jdbc(self.a.jdbc_url, "serving.monitoring_reference", properties=self.props))
        print("[MONITOR] référence reconstruite : %d classes, %d features" % (len(rows), len(CONT_FEATURES)), flush=True)

    @staticmethod
    def bucket_counts(df, feat, splits):
        """Effectifs par classe (une valeur par classe, zéro si vide) ; les nuls sont ignorés."""
        if len(splits) < 3:
            return [0] * max(len(splits) - 1, 1)
        b = Bucketizer(splits=splits, inputCol=feat, outputCol="_bin", handleInvalid="skip")
        got = {int(r["_bin"]): r["count"] for r in b.transform(df).groupBy("_bin").count().collect()}
        return [got.get(i, 0) for i in range(len(splits) - 1)]

    def drift(self, recent):
        """PSI de chaque feature continue entre la référence et les fenêtres récentes."""
        ref = self.pg("select feature, bin_idx, hi::float8 as hi, expected_pct::float8 as expected_pct from serving.monitoring_reference order by feature, bin_idx")
        if not ref and not self.a.no_reference_build:
            self.build_reference()
            ref = self.pg("select feature, bin_idx, hi::float8 as hi, expected_pct::float8 as expected_pct from serving.monitoring_reference order by feature, bin_idx")
        n = recent.count() if recent is not None else 0
        if recent is None or n < self.a.min_rows or not ref:
            self.add("max_feature_psi", "", None, self.a.psi_warn, self.a.psi_crit,
                     detail="échantillon insuffisant (%d < %d fenêtres) ou référence absente : dérive non évaluée" % (n, self.a.min_rows))
            return
        recent = recent.cache()
        psis = []
        try:
            for feat in CONT_FEATURES:
                bins = [r for r in ref if r["feature"] == feat]
                if len(bins) < 2:
                    self.add("feature_psi", feat, None, self.a.psi_warn, self.a.psi_crit, detail="référence dégénérée (< 2 classes)")
                    continue
                splits = [float("-inf")] + [b["hi"] for b in bins[:-1]] + [float("inf")]
                cur = recent.select(F.col(feat).cast("double").alias(feat))
                counts = self.bucket_counts(cur, feat, splits)
                value = ck.psi([b["expected_pct"] for b in bins], ck.proportions(counts))
                psis.append(value)
                self.add("feature_psi", feat, value, self.a.psi_warn, self.a.psi_crit, detail="%d fenêtres, %d classes" % (sum(counts), len(bins)))
        finally:
            recent.unpersist()
        self.add("max_feature_psi", "", max(psis) if psis else None, self.a.psi_warn, self.a.psi_crit, detail="maximum des PSI par feature")

    def models(self):
        """Ancienneté de la version Production de chaque modèle."""
        try:
            import mlflow
            from mlflow.tracking import MlflowClient
            mlflow.set_tracking_uri(cfg.MLFLOW_TRACKING_URI)
            client = MlflowClient()
            for name in MODELS:
                prod = [v for v in client.search_model_versions("name='%s'" % name) if v.current_stage == "Production"]
                if not prod:
                    self.add("model_production_age_days", name, None, self.a.model_warn, self.a.model_crit, status=ck.CRIT, detail="aucune version Production")
                    continue
                age = (time.time() * 1000 - prod[0].creation_timestamp) / 86400000.0
                self.add("model_production_age_days", name, age, self.a.model_warn, self.a.model_crit, detail="version %s" % prod[0].version)
        except Exception as exc:    # MLflow injoignable : c'est une panne à signaler, pas à ignorer
            self.add("model_production_age_days", "mlflow", None, self.a.model_warn, self.a.model_crit, status=ck.CRIT, detail="MLflow injoignable : %s" % str(exc)[:120])

    def run_once(self):
        """Lance tous les contrôles ; chacun est isolé : une panne de contrôle devient une ligne CRIT, jamais un arrêt."""
        self.rows = []
        recent = self.speed_recent()
        for name, fn in (("freshness", self.freshness), ("alerts", self.alerts), ("batch_lag", self.batch_lag),
                         ("quality", lambda: self.quality(recent)), ("drift", lambda: self.drift(recent)), ("models", self.models)):
            try:
                fn()
            except Exception as exc:
                self.add("check_error", name, None, 0, 0, status=ck.CRIT, detail=str(exc).splitlines()[0][:160])
        return self.rows

    def save(self, ts):
        """Ajoute le relevé à serving.monitoring_metrics (historique) et purge au-delà de la rétention."""
        data = [(ts,) + r for r in self.rows]
        self.spark.createDataFrame(data, SCHEMA).write.mode("append").jdbc(self.a.jdbc_url, "serving.monitoring_metrics", properties=self.props)
        execute_ddl(self.spark, self.a.jdbc_url, self.props,
                    ["DELETE FROM serving.monitoring_metrics WHERE ts < (now() at time zone 'utc') - interval '%d days'" % self.a.retention_days])


def report(rows):
    """Affiche le relevé et retourne le pire statut."""
    print("%-8s %-26s %-12s %12s  %s" % ("STATUT", "CONTRÔLE", "PORTÉE", "VALEUR", "DÉTAIL"))
    for name, scope, value, status, _w, _c, detail in rows:
        print("%-8s %-26s %-12s %12s  %s" % (status, name, scope, "-" if value is None else "%.4g" % value, detail))
    overall = ck.worst([r[3] for r in rows])
    print("[MONITOR] état global : %s (%d contrôles : %s)" % (overall, len(rows), ", ".join(
        "%s=%d" % (s, sum(1 for r in rows if r[3] == s)) for s in (ck.OK, ck.WARN, ck.CRIT, ck.NO_DATA))), flush=True)
    return overall


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description="Surveille le pipeline M2 et enregistre l'état de santé dans Postgres (serving.monitoring_metrics).")
    ap.add_argument("--gold", default=cfg.GOLD, help="racine Delta de la couche Gold")
    ap.add_argument("--jdbc-url", default=cfg.ANALYTICS_JDBC_URL, help="URL JDBC de analytics_db")
    ap.add_argument("--lookback-hours", type=int, default=24, help="période des fenêtres récentes pour la qualité et la dérive")
    ap.add_argument("--min-rows", type=int, default=200, help="effectif minimal pour évaluer la dérive (sinon NO_DATA)")
    ap.add_argument("--no-jdbc", action="store_true", help="afficher sans écrire dans Postgres")
    ap.add_argument("--refresh-reference", action="store_true", help="reconstruire la distribution de référence avant les contrôles")
    ap.add_argument("--no-reference-build", action="store_true", help="ne pas construire la référence si elle est absente")
    ap.add_argument("--reference-fraction", type=float, default=0.2, help="fraction du train réel utilisée pour la référence")
    ap.add_argument("--loop-seconds", type=int, default=0, help="0 = un seul relevé ; sinon répète toutes les N secondes")
    ap.add_argument("--runs", type=int, default=0, help="avec --loop-seconds : nombre de relevés (0 = jusqu'à l'arrêt)")
    ap.add_argument("--retention-days", type=int, default=30, help="durée de conservation de l'historique")
    ap.add_argument("--fail-on-crit", action="store_true", help="code de sortie 2 si un contrôle est CRIT (pour Airflow)")
    for name, w, c, hlp in (("fresh", 5, 15, "retard des fenêtres servies (minutes)"), ("delay", 120, 180, "délai p95 de détection (secondes)"),
                            ("batch", 24, 72, "retard du batch (heures)"), ("null", 0.2, 0.5, "taux de nuls maximal"),
                            ("psi", 0.1, 0.25, "PSI par feature"), ("model", 30, 90, "âge du modèle Production (jours)")):
        ap.add_argument("--%s-warn" % name, type=float, default=w, help="seuil WARN : " + hlp)
        ap.add_argument("--%s-crit" % name, type=float, default=c, help="seuil CRIT : " + hlp)
    ap.add_argument("--live-delay-max", type=int, default=300, help="au-delà (secondes), une alerte est considérée comme rejouée et exclue du délai")
    ap.add_argument("--cover-crit", type=int, default=4, help="CRIT si moins de N symboles vus sur 30 min")
    return ap.parse_args(argv)


def main():
    args = parse_args()
    spark = SparkSession.builder.appName("CryptoSentinel-Monitor").config("spark.sql.session.timeZone", "UTC").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    mon = Monitor(spark, args)
    execute_ddl(spark, args.jdbc_url, mon.props, DDL)
    if args.refresh_reference:
        mon.build_reference()
    overall, done = ck.OK, 0
    while True:
        ts = datetime.utcnow()
        overall = report(mon.run_once())
        if not args.no_jdbc:
            mon.save(ts)
        done += 1
        if not args.loop_seconds or (args.runs and done >= args.runs):
            break
        time.sleep(args.loop_seconds)
    spark.stop()
    if args.fail_on_crit and overall == ck.CRIT:
        sys.exit(2)


if __name__ == "__main__":
    main()
