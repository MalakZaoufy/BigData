"""Utilitaires communs aux jobs ML : MLflow, versions des données, graphiques (matplotlib optionnel)."""
import json
import os
import sys

PLOT_LIB = os.getenv("ML_PLOT_LIB", "/opt/spark-apps/data/_pylib_plot")


def git_commit(cli_value=None):
    """Le conteneur n'a pas git : le commit est passé par --git-commit ou la variable GIT_COMMIT."""
    return cli_value or os.getenv("GIT_COMMIT") or "unknown"


def _matplotlib():
    """matplotlib est installé hors image (scripts/setup_ml_deps.sh) : ajouté en FIN de sys.path (n'écrase rien)."""
    if os.path.isdir(PLOT_LIB) and PLOT_LIB not in sys.path:
        sys.path.append(PLOT_LIB)
    os.environ.setdefault("MPLCONFIGDIR", "/tmp/mplconfig")
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        return plt
    except Exception:  # pragma: no cover - dégradation propre
        return None


def delta_version(spark, path):
    """Version Delta lue pour l'entraînement (traçabilité des données : time travel possible)."""
    from delta.tables import DeltaTable
    try:
        return int(DeltaTable.forPath(spark, path).history(1).select("version").first()[0])
    except Exception:
        return -1


def log_confusion_matrix(mlflow, tn, fp, fn, tp, name="confusion_matrix.png", title="Matrice de confusion (test réel)"):
    """Logge la matrice en PNG si matplotlib est disponible, sinon en JSON (jamais d'échec du job)."""
    payload = {"tn": tn, "fp": fp, "fn": fn, "tp": tp}
    mlflow.log_dict(payload, name.replace(".png", ".json"))
    plt = _matplotlib()
    if plt is None:
        return False
    fig, ax = plt.subplots(figsize=(4.2, 3.8))
    mat = [[tn, fp], [fn, tp]]
    ax.imshow(mat, cmap="Blues")
    for i in range(2):
        for j in range(2):
            ax.text(j, i, "{:,}".format(mat[i][j]), ha="center", va="center",
                    color="white" if mat[i][j] > max(tn, 1) / 2 else "black")
    ax.set_xticks([0, 1])
    ax.set_xticklabels(["prédit 0", "prédit 1"])
    ax.set_yticks([0, 1])
    ax.set_yticklabels(["réel 0", "réel 1"])
    ax.set_title(title, fontsize=9)
    fig.tight_layout()
    mlflow.log_figure(fig, name)
    plt.close(fig)
    return True


def log_feature_importances(mlflow, names, values, name="feature_importances.png"):
    pairs = sorted(zip(names, [float(v) for v in values]), key=lambda x: x[1], reverse=True)
    mlflow.log_dict({k: v for k, v in pairs}, name.replace(".png", ".json"))
    plt = _matplotlib()
    if plt is None:
        return False
    fig, ax = plt.subplots(figsize=(6, 4))
    ax.barh([p[0] for p in pairs][::-1], [p[1] for p in pairs][::-1], color="#2a6fb0")
    ax.set_title("Importance des features", fontsize=10)
    fig.tight_layout()
    mlflow.log_figure(fig, name)
    plt.close(fig)
    return True


def setup_mlflow(experiment):
    import mlflow
    mlflow.set_tracking_uri(os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000"))
    mlflow.set_experiment(experiment)
    return mlflow


def dumps(obj):
    return json.dumps(obj, ensure_ascii=False, default=str)
