from pathlib import Path

from app.data.honesty import LIMITS

ROOT = Path(__file__).resolve().parents[2]
DOC = (ROOT / "docs" / "m2_metrics_source.md").read_text(encoding="utf-8")


def test_expected_keys():
    assert {"pump_precision_real", "synthetic_share", "latency", "psi_drift", "batch_lag", "oos_scoring"} <= set(LIMITS)


def test_every_cited_number_appears_in_source_doc():
    for key, lim in LIMITS.items():
        assert lim.source.startswith("docs/") and (ROOT / lim.source.split(" ")[0]).exists(), key
        for n in lim.numbers:
            assert n in DOC, "%s: %r absent de m2_metrics_source.md" % (key, n)


def test_pump_precision_is_honest():
    t = LIMITS["pump_precision_real"].text
    assert "0,13" in t and "9 positifs réels" in t and "53" in t
