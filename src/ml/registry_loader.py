"""Chargement des modèles `Production` du MLflow Model Registry dans un cluster Spark multi-conteneurs."""
import os

def load_registry_model(spark, name, stage="Production"):
    """Charge le modèle `stage` du Model Registry dans un cluster multi-conteneurs.

    mlflow.spark.load_model télécharge dans un dossier LOCAL du driver, invisible de l'exécuteur (autre conteneur) :
    on copie donc l'artefact sur MinIO (s3a) puis on le charge depuis là. Chemin versionné : nom_vN_<run>.
    """
    import mlflow
    from mlflow.tracking import MlflowClient
    from pyspark.ml import PipelineModel
    mlflow.set_tracking_uri(os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000"))
    mv = MlflowClient().get_latest_versions(name, [stage])[0]
    dst = "s3a://lakehouse/tmp/models/%s_v%s_%s" % (name, mv.version, mv.run_id[:8])   # run_id : évite de réutiliser un cache d'un ancien modèle de même numéro
    jvm, conf = spark._jvm, spark._jsc.hadoopConfiguration()
    dst_path = jvm.org.apache.hadoop.fs.Path(dst)
    fs = dst_path.getFileSystem(conf)
    if not fs.exists(dst_path):
        local = mlflow.artifacts.download_artifacts(artifact_uri="models:/%s/%s" % (name, stage))
        fs.copyFromLocalFile(False, True, jvm.org.apache.hadoop.fs.Path("file:" + os.path.join(local, "sparkml")), dst_path)
    return PipelineModel.load(dst), mv.version

