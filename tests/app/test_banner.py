from datetime import datetime, timezone

from app.data.result import Result
from app.ui.banner import banner_html
from app.ui.components import limit_note_html, na, risk_badge


def test_snapshot_never_says_live():
    r = Result(data=1, source="snapshot", as_of=datetime(2026, 12, 6, 14, 58, tzinfo=timezone.utc))
    h = banner_html(r)
    assert "EN DIRECT" not in h and "DONNÉES DU 2026-12-06 14:58 UTC" in h and "hors ligne" in h


def test_live_shows_time():
    r = Result(data=1, source="live", as_of=datetime(2026, 12, 20, 9, 5, 7, tzinfo=timezone.utc))
    h = banner_html(r)
    assert "EN DIRECT" in h and "09:05:07" in h and "cs-live" in h


def test_empty_escapes_error():
    h = banner_html(Result(error="<script>alert(1)</script>"))
    assert "<script>" not in h and "&lt;script&gt;" in h and "AUCUNE DONNÉE" in h


def test_na():
    assert na(float("nan")) == "n/a" and na(None) == "n/a" and na(0) == "0"


def test_risk_badge_has_text_and_escapes():
    assert "Rouge" in risk_badge("Rouge") and "cs-rouge" in risk_badge("Rouge")
    assert "<b>" not in risk_badge("<b>x</b>")


def test_limit_note_has_source():
    h = limit_note_html("latency")
    assert "31 à 63 s" in h and "m2_metrics_source.md" in h
