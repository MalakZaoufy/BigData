"""Enregistre les meilleurs runs dans le MLflow Model Registry et promeut en Production SEULEMENT s'ils battent l'actuel.

  cryptosentinel_pump_dump  : expérience cryptosentinel-pump-dump,  métrique `pr_auc` (plus haut = mieux)
  cryptosentinel_volatility : expérience cryptosentinel-volatility, métrique `rmse`   (plus bas  = mieux)

Règle : le meilleur run de l'expérience devient une nouvelle version du modèle enregistré ; il passe en `Production`
(alias `champion`) si aucune version Production n'existe ou s'il est strictement meilleur que celle-ci ; sinon il reste en
`Staging`. La décision et les deux valeurs comparées sont écrites en tag de la version et affichées (traçabilité).

Exécution :
  docker exec cs-spark-master python3 /opt/spark-apps/src/ml/promote_models.py
"""
import argparse
import os
import sys
import warnings

warnings.filterwarnings("ignore")
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

import mlflow  # noqa: E402
from mlflow.tracking import MlflowClient  # noqa: E402

from common import config as cfg  # noqa: E402

TARGETS = [
    {"experiment": "cryptosentinel-pump-dump", "model": "cryptosentinel_pump_dump", "metric": "pr_auc", "higher": True},
    {"experiment": "cryptosentinel-volatility", "model": "cryptosentinel_volatility", "metric": "rmse", "higher": False},
]
ALIAS = "champion"


def better(new, old, higher):
    """Vrai si `new` est strictement meilleur que `old` (selon le sens de la métrique)."""
    return new > old if higher else new < old


def has_model_data(client, run_id):
    """Vrai si les données du modèle Spark ont bien été envoyées (et pas seulement des fichiers _SUCCESS)."""
    try:
        names = [a.path for a in client.list_artifacts(run_id, "model/sparkml/metadata")]
        return any(n.endswith("part-00000") for n in names)
    except Exception:
        return False


def promote(client, t):
    """Enregistre le meilleur run terminé et le promeut en Production s'il bat la version actuelle."""
    exp = client.get_experiment_by_name(t["experiment"])
    if exp is None:
        print("[SKIP] expérience introuvable : %s" % t["experiment"])
        return
    order = "metrics.%s %s" % (t["metric"], "DESC" if t["higher"] else "ASC")
    candidates = client.search_runs([exp.experiment_id], filter_string="attributes.status = 'FINISHED' and metrics.%s > -1e18" % t["metric"], order_by=[order],
                                    max_results=20)
    # Seuls les runs TERMINÉS sont candidats : un run planté après le log du modèle ne doit jamais être promu.
    # Garde-fou : un modèle dont les données n'ont pas été uploadées (seulement des _SUCCESS) est inutilisable.
    runs = [r for r in candidates if has_model_data(client, r.info.run_id)][:1]
    if not runs:
        print("[SKIP] aucun run avec la métrique %s dans %s" % (t["metric"], t["experiment"]))
        return
    run = runs[0]
    new_val = run.data.metrics[t["metric"]]
    name = t["model"]
    try:
        client.get_registered_model(name)
    except Exception:
        client.create_registered_model(name)

    # Idempotence : ne pas ré-enregistrer deux fois le même run.
    versions = client.search_model_versions("name='%s'" % name)
    existing = [v for v in versions if v.run_id == run.info.run_id]
    mv = existing[0] if existing else client.create_model_version(name, "runs:/%s/model" % run.info.run_id, run.info.run_id)

    prod = [v for v in versions if v.current_stage == "Production" and v.version != mv.version]
    old_val = None
    if prod:
        old_val = client.get_run(prod[0].run_id).data.metrics.get(t["metric"])
    promote_it = old_val is None or better(new_val, old_val, t["higher"])
    if mv.current_stage == "Production":
        decision = "déjà en Production (aucun changement)"
        stage = "Production"
    elif promote_it:
        for v in prod:   # l'ancien champion est archivé, jamais supprimé (retour arrière possible)
            client.transition_model_version_stage(name, v.version, "Archived")
        client.transition_model_version_stage(name, mv.version, "Production")
        client.set_registered_model_alias(name, ALIAS, mv.version)
        stage = "Production"
        decision = "PROMU : %s=%.6f %s %s" % (t["metric"], new_val, "bat" if old_val is not None else "(aucun modèle en prod)",
                                              ("%.6f" % old_val) if old_val is not None else "")
    else:
        client.transition_model_version_stage(name, mv.version, "Staging")
        stage = "Staging"
        decision = "NON PROMU : %s=%.6f ne bat pas la prod (%.6f)" % (t["metric"], new_val, old_val)
    client.set_model_version_tag(name, mv.version, "promotion_decision", decision)
    client.set_model_version_tag(name, mv.version, "compared_metric", t["metric"])
    client.set_model_version_tag(name, mv.version, "git_commit", run.data.params.get("git_commit", "unknown"))
    print("[%s] %s v%s (run %s, modèle=%s) -> %s | %s" % (
        t["experiment"], name, mv.version, run.info.run_id[:8], run.data.params.get("model", "?"), stage, decision))


def main():
    ap = argparse.ArgumentParser(description="Enregistre le meilleur run de chaque expérience et le promeut en Production s'il bat l'actuel.")
    ap.add_argument("--tracking-uri", default=cfg.MLFLOW_TRACKING_URI, help="serveur MLflow (défaut : variable MLFLOW_TRACKING_URI)")
    ap.add_argument("--only", choices=[t["model"] for t in TARGETS], help="ne traiter qu'un modèle")
    args = ap.parse_args()
    mlflow.set_tracking_uri(args.tracking_uri)
    client = MlflowClient()
    for t in TARGETS:
        if args.only is None or args.only == t["model"]:
            promote(client, t)


if __name__ == "__main__":
    main()
