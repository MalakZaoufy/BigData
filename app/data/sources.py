"""Configuration lue dans l'environnement (jamais de secret en dur). Charge `.env` s'il existe, sans écraser l'environnement."""
import os
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def load_dotenv(path: Path = ROOT / ".env") -> None:
    """Charge KEY=VALUE du fichier .env local (ignoré par Git) dans os.environ, sans écraser l'existant."""
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


@dataclass(frozen=True)
class Settings:
    pg_host: str
    pg_port: int
    pg_db: str
    pg_user: str
    pg_password: str = field(repr=False)
    mlflow_url: str
    marquez_url: str
    minio_endpoint: str
    minio_key: str = field(repr=False)
    minio_secret: str = field(repr=False)
    kafka_bootstrap: str
    spark_ui_url: str
    enable_demo_actions: bool


def get_settings() -> Settings:
    """Construit les réglages à partir de l'environnement (hôte local par défaut)."""
    e = os.environ.get
    return Settings(
        pg_host=e("PG_HOST", "localhost"), pg_port=int(e("PG_PORT", "5432")), pg_db=e("PG_DB", "analytics_db"),
        pg_user=e("POSTGRES_USER", ""), pg_password=e("POSTGRES_PASSWORD", ""),
        mlflow_url=e("MLFLOW_URL", "http://localhost:%s" % e("MLFLOW_HOST_PORT", "5000")),
        marquez_url=e("MARQUEZ_URL", "http://localhost:5001"),
        minio_endpoint=e("MINIO_HOST_ENDPOINT", "http://localhost:9000"),
        minio_key=e("MINIO_ROOT_USER", ""), minio_secret=e("MINIO_ROOT_PASSWORD", ""),
        kafka_bootstrap=e("KAFKA_HOST_BOOTSTRAP", "localhost:29092"),
        spark_ui_url=e("SPARK_UI_URL", "http://localhost:8081"),
        enable_demo_actions=e("ENABLE_DEMO_ACTIONS", "0") == "1",
    )
