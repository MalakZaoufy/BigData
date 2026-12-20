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


def test_live_but_stale_data_is_flagged():
    from datetime import timedelta
    now = datetime(2026, 12, 20, 9, 5, 7, tzinfo=timezone.utc)
    r = Result(data=1, source="live", as_of=now, data_ts=now - timedelta(days=7))
    h = banner_html(r)
    assert "EN DIRECT" in h and "ancienne" in h and "2026-12-13" in h


def test_live_fresh_data_not_flagged():
    from datetime import timedelta
    now = datetime(2026, 12, 20, 9, 5, 7, tzinfo=timezone.utc)
    h = banner_html(Result(data=1, source="live", as_of=now, data_ts=now - timedelta(minutes=2)))
    assert "ancienne" not in h


def test_status_labels_always_have_text():
    from app.ui.components import status_label
    for s in ("OK", "WARN", "CRIT", "NO_DATA"):
        assert s in status_label(s)
    assert status_label("<b>") != "<b>"


def test_snapshot_banner_shows_age_of_data():
    r = Result(data=1, source="snapshot", as_of=datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc), data_ts=datetime(2026, 12, 13, 17, 7, tzinfo=timezone.utc))
    h = banner_html(r)
    assert "EN DIRECT" not in h and "2026-12-20 10:00" in h and "dernière donnée du 2026-12-13 17:07" in h
