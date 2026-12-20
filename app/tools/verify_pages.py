"""Rend chaque page avec les VRAIES sources (aucun faux) et rapporte : exception éventuelle, bandeaux affichés (direct / instantané / vide).
Usage : app/.venv/bin/python -m app.tools.verify_pages <étiquette>   (stack allumée ou éteinte). Sortie 1 si une page lève une exception."""
import re
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from streamlit.testing.v1 import AppTest  # noqa: E402

from app.data.sources import get_settings, load_dotenv  # noqa: E402

PAGES = ["1_vue_ensemble", "2_marche_direct", "3_alertes", "4_analyse_olap", "5_modeles_ml", "6_surveillance", "7_gouvernance", "8_demo"]


def banners(at) -> list:
    out = []
    for m in at.markdown:
        for kind, pat in (("EN DIRECT", r"EN DIRECT[^<]*"), ("INSTANTANÉ", r"DONNÉES DU[^<]*"), ("VIDE", r"AUCUNE DONNÉE[^<]*")):
            for f in re.findall(pat, m.value):
                out.append("%s: %s" % (kind, f.strip()[:110]))
    return out


def main(label: str) -> int:
    load_dotenv()
    s = get_settings()
    print("Vérification des pages — %s — %s UTC" % (label, datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")))
    print("Cibles : postgres=%s:%s mlflow=%s marquez=%s minio=%s kafka=%s (aucun identifiant affiché)" % (s.pg_host, s.pg_port, s.mlflow_url, s.marquez_url, s.minio_endpoint, s.kafka_bootstrap))
    failed = 0
    for p in PAGES:
        t = time.time()
        at = AppTest.from_file(str(ROOT / "app" / "views" / (p + ".py")), default_timeout=90)
        at.run()
        dt = time.time() - t
        exc = [e.value[:200] for e in at.exception]
        status = "ERREUR" if exc else "OK"
        failed += bool(exc)
        print("\n[%s] %s (%.1f s) — %d éléments markdown, %d tableaux, %d métriques" % (status, p, dt, len(at.markdown), len(at.dataframe), len(at.metric)))
        for e in exc:
            print("   EXCEPTION: %s" % e)
        seen = []
        for b in banners(at):
            if b not in seen:
                seen.append(b)
        for b in seen:
            print("   bandeau  %s" % b)
        if not seen:
            print("   (aucun bandeau : page sans source ou arrêtée avant)")
    print("\nRÉSULTAT : %d page(s) en erreur sur %d" % (failed, len(PAGES)))
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1] if len(sys.argv) > 1 else "stack"))
