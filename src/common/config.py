"""Configuration centralisée de M2 : variables d'environnement avec des valeurs par défaut adaptées à la stack Docker.

Aucun secret n'est stocké ici : l'identifiant et le mot de passe Postgres viennent de POSTGRES_USER / POSTGRES_PASSWORD.
"""
import os

# --- Lakehouse (MinIO via S3A)
LAKEHOUSE_BUCKET = os.getenv("LAKEHOUSE_BUCKET", "lakehouse")
LAKEHOUSE = "s3a://%s" % LAKEHOUSE_BUCKET
SILVER = os.getenv("SILVER_PATH", LAKEHOUSE + "/silver")
GOLD = os.getenv("GOLD_PATH", LAKEHOUSE + "/gold")
CHECKPOINTS = os.getenv("CHECKPOINT_PATH", LAKEHOUSE + "/checkpoints")
TMP = os.getenv("LAKEHOUSE_TMP_PATH", LAKEHOUSE + "/tmp")

# --- Services
MLFLOW_TRACKING_URI = os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
ANALYTICS_JDBC_URL = os.getenv(
    "ANALYTICS_JDBC_URL",
    "jdbc:postgresql://%s:%s/%s" % (os.getenv("PG_HOST", "postgres"), os.getenv("PG_PORT", "5432"), os.getenv("ANALYTICS_DB", "analytics_db")),
)


def jdbc_props(required=False):
    """Propriétés JDBC Postgres. required=True : lève une KeyError claire si POSTGRES_USER/PASSWORD sont absents."""
    get = (lambda k: os.environ[k]) if required else (lambda k: os.getenv(k, ""))
    return {"user": get("POSTGRES_USER"), "password": get("POSTGRES_PASSWORD"), "driver": "org.postgresql.Driver"}
