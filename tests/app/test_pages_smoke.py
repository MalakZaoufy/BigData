"""Rendu de chaque page avec des sources factices (live, vide). Aucune exception ne doit apparaître."""
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pytest
from streamlit.testing.v1 import AppTest

from app.data import delta_reader, postgres
from app.data.result import Result

PAGES = str(Path(__file__).resolve().parents[2] / "app" / "views") + "/"
NOW = datetime(2026, 12, 20, 10, 0, tzinfo=timezone.utc)


@pytest.fixture(autouse=True)
def _clean(tmp_path, monkeypatch):
    monkeypatch.setenv("SNAPSHOT_DIR", str(tmp_path))
    import streamlit as st
    st.cache_data.clear()


def live(df):
    return Result(data=df, source="live", as_of=NOW, data_ts=NOW)


def windows():
    rows = []
    for i, sym in enumerate(postgres.SYMBOLS):
        for m in range(3):
            rows.append(dict(symbol=sym, window_start=pd.Timestamp("2026-12-20 09:5%d:00" % (7 + m)), close=1.0 + i + m / 10, volume=10.0, vwap=1.0, return_1m=0.001, return_5m=0.002,
                             volume_zscore_30m=0.5, buy_pressure_ratio=0.5, realized_vol_15m=0.001, avg_spread_bps=1.0, avg_orderbook_imbalance=0.1,
                             pump_score=0.9 if (sym == "PEPEUSDT" and m == 2) else 0.1, predicted_vol_5m=0.0012, category="Memecoin", market_session="Europe"))
    return pd.DataFrame(rows)


def run(page, **timeout):
    at = AppTest.from_file(PAGES + page, default_timeout=30)
    at.run()
    return at


def test_marche_live(monkeypatch):
    monkeypatch.setattr(postgres, "fetch_latest_windows", lambda: live(windows()))
    monkeypatch.setattr(delta_reader, "fetch_ohlc", lambda s, m: Result(error="down"))
    monkeypatch.setattr(postgres, "fetch_candles", lambda s, m: live(windows().query("symbol == 'PEPEUSDT'")))
    at = run("2_marche_direct.py")
    assert not at.exception
    html_all = " ".join(m.value for m in at.markdown)
    assert "EN DIRECT" in html_all and "Rouge" in html_all and "Vert" in html_all


def test_marche_empty_table(monkeypatch):
    monkeypatch.setattr(postgres, "fetch_latest_windows", lambda: live(windows().iloc[0:0]))
    monkeypatch.setattr(delta_reader, "fetch_ohlc", lambda s, m: Result(error="down"))
    monkeypatch.setattr(postgres, "fetch_candles", lambda s, m: Result(error="down"))
    at = run("2_marche_direct.py")
    assert not at.exception
    assert any("Aucune fenêtre" in w.value for w in at.warning)


def test_marche_all_down(monkeypatch):
    monkeypatch.setattr(postgres, "fetch_latest_windows", lambda: Result(error="ConnectionError: refused"))
    monkeypatch.setattr(delta_reader, "fetch_ohlc", lambda s, m: Result(error="down"))
    monkeypatch.setattr(postgres, "fetch_candles", lambda s, m: Result(error="down"))
    at = run("2_marche_direct.py")
    assert not at.exception
    assert "AUCUNE DONNÉE" in " ".join(m.value for m in at.markdown)


def alerts():
    return pd.DataFrame([
        dict(alert_id="a1", symbol="PEPEUSDT", window_start=pd.Timestamp("2026-12-20 09:58:00"), pump_score=0.97, predicted_vol_5m=0.005, risk_level="Rouge",
             reason="modèle pump_score=0.97 | <script>alert(1)</script>", created_at=pd.Timestamp("2026-12-20 09:58:31"), updated_at=pd.Timestamp("2026-12-20 09:59:01")),
        dict(alert_id="a2", symbol="DOGEUSDT", window_start=pd.Timestamp("2026-12-20 09:00:00"), pump_score=0.6, predicted_vol_5m=0.004, risk_level="Orange",
             reason="modèle pump_score=0.60", created_at=pd.Timestamp("2026-12-20 09:10:00"), updated_at=pd.Timestamp("2026-12-20 09:10:00")),
    ])


def _patch_alerts(monkeypatch, frame):
    monkeypatch.setattr(postgres, "fetch_alerts", lambda hours=24, symbols=postgres.SYMBOLS, levels=postgres.LEVELS: live(frame))
    monkeypatch.setattr(postgres, "fetch_alert_delay", lambda live_max_s=300: live(pd.DataFrame([dict(live_n=1, replayed_n=1, p50_s=31.0, p95_s=63.0)])))
    monkeypatch.setattr(postgres, "fetch_window_features", lambda s, w: live(windows().query("symbol == 'PEPEUSDT'").tail(1)))


def test_alertes_live(monkeypatch):
    _patch_alerts(monkeypatch, alerts())
    at = run("3_alertes.py")
    assert not at.exception
    html_all = " ".join(m.value for m in at.markdown)
    assert "EN DIRECT" in html_all and "<script>" not in html_all and "31 à 63 s" in html_all


def test_alertes_no_alert_rows(monkeypatch):
    _patch_alerts(monkeypatch, alerts().iloc[0:0])
    at = run("3_alertes.py")
    assert not at.exception and any("Aucune alerte" in i.value for i in at.info)


def test_alertes_pg_down(monkeypatch):
    monkeypatch.setattr(postgres, "fetch_alerts", lambda *a, **k: Result(error="ConnectionError"))
    monkeypatch.setattr(postgres, "fetch_alert_delay", lambda *a, **k: Result(error="ConnectionError"))
    at = run("3_alertes.py")
    assert not at.exception and "AUCUNE DONNÉE" in " ".join(m.value for m in at.markdown)


# ---------- Vue d'ensemble ----------
def _overview_patches(monkeypatch, down=False):
    from app.data import kafka_probe
    svc = pd.DataFrame([dict(service=n, status="down" if down else "up", endpoint="localhost:1") for n in ("Postgres", "MinIO", "Kafka", "MLflow", "Marquez", "Spark UI")])
    monkeypatch.setattr(kafka_probe, "probe_services", lambda: live(svc))
    vol = pd.DataFrame([dict(couche="Bronze · trades", table="bronze/trades", lignes=100, version=2, fichiers=3),
                        dict(couche="Gold · batch", table="gold/gold_market_windows", lignes=float("nan"), version=float("nan"), fichiers=float("nan"))])
    monkeypatch.setattr(delta_reader, "fetch_layer_volumes", lambda: Result(error="down") if down else live(vol))
    wm = {"watermark_ts": "2026-12-03T14:58:00+00:00", "computed_at": "2026-12-06T22:25:34+00:00", "rows_total": 5, "runs": 9}
    monkeypatch.setattr(delta_reader, "fetch_watermark", lambda: Result(error="down") if down else live(wm))
    off = pd.DataFrame([dict(topic="binance.trades.raw", partition=0, begin=5, end=5, messages=0)])
    monkeypatch.setattr(kafka_probe, "fetch_offsets", lambda: Result(error="down") if down else live(off))


def test_overview_live(monkeypatch):
    _overview_patches(monkeypatch)
    at = run("1_vue_ensemble.py")
    assert not at.exception
    assert "EN DIRECT" in " ".join(m.value for m in at.markdown)


def test_overview_everything_down(monkeypatch):
    _overview_patches(monkeypatch, down=True)
    at = run("1_vue_ensemble.py")
    assert not at.exception


# ---------- Surveillance ----------
def _monitor(status_list=("OK", "WARN", "CRIT", "NO_DATA")):
    rows = [dict(ts=pd.Timestamp("2026-12-06 23:31:36"), check_name="feature_psi", scope="realized_vol_15m", value=2.7, status="CRIT", warn_threshold=0.1, crit_threshold=0.25, detail=""),
            dict(ts=pd.Timestamp("2026-12-06 23:31:36"), check_name="feature_psi", scope="volume_zscore_30m", value=0.05, status="OK", warn_threshold=0.1, crit_threshold=0.25, detail=""),
            dict(ts=pd.Timestamp("2026-12-06 23:31:36"), check_name="batch_watermark_lag_h", scope="", value=80.5, status="WARN", warn_threshold=24, crit_threshold=72, detail="<b>x</b>"),
            dict(ts=pd.Timestamp("2026-12-06 23:31:36"), check_name="feature_psi", scope="return_1m", value=float("nan"), status="NO_DATA", warn_threshold=0.1, crit_threshold=0.25, detail="")]
    return pd.DataFrame(rows)


def test_surveillance_live(monkeypatch):
    monkeypatch.setattr(postgres, "fetch_monitoring_latest", lambda: live(_monitor()))
    monkeypatch.setattr(postgres, "fetch_monitoring_history", lambda c, s="", days=30: live(pd.DataFrame({"ts": [pd.Timestamp("2026-12-06")], "value": [1.0], "status": ["OK"]})))
    at = run("6_surveillance.py")
    assert not at.exception
    html_all = " ".join(m.value for m in at.markdown)
    for s in ("OK", "WARN", "CRIT", "NO_DATA"):
        assert s in html_all
    assert "<b>x</b>" not in html_all


def test_surveillance_down(monkeypatch):
    monkeypatch.setattr(postgres, "fetch_monitoring_latest", lambda: Result(error="down"))
    monkeypatch.setattr(postgres, "fetch_monitoring_history", lambda c, s="", days=30: Result(error="down"))
    at = run("6_surveillance.py")
    assert not at.exception and "AUCUNE DONNÉE" in " ".join(m.value for m in at.markdown)


# ---------- OLAP ----------
def _cube():
    rows = []
    for cat in ("Large Cap", "Memecoin"):
        for sess in ("Asie", "Europe"):
            for risk in ("Normal", "Suspicion Pump & Dump"):
                rows.append(dict(categorie=cat, session=sess, niveau_risque=risk, g1=0, g2=0, g3=0, fenetres=100, alertes=5 if risk != "Normal" else 0, vol_realisee=0.001, vol_predite=0.0011))
    rows.append(dict(categorie="TOUS", session="TOUS", niveau_risque="TOUS", g1=1, g2=1, g3=1, fenetres=400, alertes=10, vol_realisee=0.001, vol_predite=0.001))
    return pd.DataFrame(rows)


def _patch_olap(monkeypatch, down=False):
    err = Result(error="down")
    monkeypatch.setattr(postgres, "fetch_olap_cube", lambda oos_only=True: err if down else live(_cube()))
    monkeypatch.setattr(postgres, "fetch_olap_rollup", lambda oos_only=True: err if down else live(pd.DataFrame([dict(categorie="Memecoin", actif="PEPEUSDT", g1=0, g2=0, volume_usdt=1e6, vol_realisee=0.001, alertes=3, fenetres=50)])))
    monkeypatch.setattr(postgres, "fetch_olap_rank", lambda oos_only=True, top=10: err if down else live(pd.DataFrame([dict(rang=1, symbol="PEPEUSDT", category="Memecoin", market_session="Asie", fenetres=50, alertes=3, pct_alertes=6.0, score_moyen=0.2)])))
    monkeypatch.setattr(postgres, "fetch_olap_layers", lambda: err if down else live(pd.DataFrame([dict(layer_source="batch", fenetres=10, alertes=1, score_moyen=0.1, debut=pd.Timestamp("2026-01-01"), fin=pd.Timestamp("2026-12-03")),
                                                                                                    dict(layer_source="speed", fenetres=5, alertes=1, score_moyen=0.3, debut=pd.Timestamp("2026-12-03"), fin=pd.Timestamp("2026-12-13"))])))


def test_olap_live_and_title_mentions_out_of_sample(monkeypatch):
    _patch_olap(monkeypatch)
    at = run("4_analyse_olap.py")
    assert not at.exception
    text = " ".join(m.value for m in at.markdown) + " ".join(t.value for t in at.title) + " ".join(s.value for s in at.subheader)
    assert "hors échantillon" in text


def test_olap_down(monkeypatch):
    _patch_olap(monkeypatch, down=True)
    assert not run("4_analyse_olap.py").exception


# ---------- Modèles ML ----------
def _patch_ml(monkeypatch, down=False):
    from app.data import mlflow_client
    err = Result(error="down")
    exps = pd.DataFrame([dict(experiment_id="2", name="cryptosentinel-pump-dump"), dict(experiment_id="3", name="cryptosentinel-volatility")])
    runs = pd.DataFrame([
        {"run_id": "r1" * 16, "status": "FINISHED", "start_time": pd.Timestamp("2026-12-06", tz="UTC"), "run_name": "pump_dump_random_forest", "m.pr_auc": 0.424242, "m.cv_pr_auc": 0.6, "m.test_real_pr_auc": 0.2,
         "m.test_real_precision": 0.13, "m.test_real_recall": 0.88, "m.real_precision_at_0.3": 0.1, "m.real_precision_at_0.5": 0.12, "m.real_recall_at_0.3": 0.9, "m.real_recall_at_0.5": 0.8},
        {"run_id": "r2" * 16, "status": "FINISHED", "start_time": pd.Timestamp("2026-12-06", tz="UTC"), "run_name": "pump_dump_gbt", "m.pr_auc": 0.3, "m.cv_pr_auc": 0.7, "m.test_real_pr_auc": 0.28},
        {"run_id": "r3" * 16, "status": "FAILED", "start_time": pd.Timestamp("2026-12-05", tz="UTC"), "run_name": "old", "m.pr_auc": float("nan")}])
    reg = pd.DataFrame([dict(model="cryptosentinel_pump_dump", version="1", stage="Production", run_id="r1" * 16, created=pd.Timestamp("2026-12-03", tz="UTC"))])
    monkeypatch.setattr(mlflow_client, "fetch_experiments", lambda: err if down else live(exps))
    monkeypatch.setattr(mlflow_client, "fetch_runs", lambda eid: err if down else live(runs))
    monkeypatch.setattr(mlflow_client, "fetch_registry", lambda: err if down else live(reg))
    monkeypatch.setattr(mlflow_client, "fetch_feature_importance", lambda rid: err if down else live(pd.DataFrame({"feature": ["return_15m"], "importance": [0.35]})))


def test_ml_numbers_come_from_source(monkeypatch):
    _patch_ml(monkeypatch)
    at = run("5_modeles_ml.py")
    assert not at.exception
    shown = " ".join(str(df.value.to_string()) for df in at.dataframe) + " ".join(m.value for m in at.metric)
    assert "0.4242" in shown                      # pr_auc de la source factice, jamais une constante de la page
    assert "embargo" in " ".join(m.value for m in at.markdown).lower()


def test_ml_down(monkeypatch):
    _patch_ml(monkeypatch, down=True)
    at = run("5_modeles_ml.py")
    assert not at.exception and "AUCUNE DONNÉE" in " ".join(m.value for m in at.markdown)


# ---------- Gouvernance ----------
def _patch_gov(monkeypatch, down=False, dev_preview=True):
    from app.data import marquez_client
    err = Result(error="down")
    gx = pd.DataFrame([dict(run_ts_utc=pd.Timestamp("2026-12-13 15:32"), suite_name="suite_orderbook", evaluated_expectations=5, successful_expectations=5, unsuccessful_expectations=0, success_percent=100.0, success=True,
                            source_file="dev_preview" if dev_preview else "gx_run.json")])
    monkeypatch.setattr(postgres, "fetch_gx_quality", lambda: err if down else live(gx))
    monkeypatch.setattr(marquez_client, "fetch_namespaces", lambda: err)
    monkeypatch.setattr(marquez_client, "fetch_datasets", lambda ns: err)
    monkeypatch.setattr(marquez_client, "fetch_jobs", lambda ns: err)
    monkeypatch.setattr(marquez_client, "fetch_lineage", lambda n, d=5: err)
    monkeypatch.setattr(delta_reader, "fetch_gdpr_aggregates", lambda p: err)


def test_governance_flags_dev_preview(monkeypatch):
    _patch_gov(monkeypatch)
    at = run("7_gouvernance.py")
    assert not at.exception
    assert any("aperçu" in w.value for w in at.warning)


def test_governance_real_gx_not_flagged(monkeypatch):
    _patch_gov(monkeypatch, dev_preview=False)
    at = run("7_gouvernance.py")
    assert not at.exception and not any("aperçu" in w.value for w in at.warning)


def test_governance_everything_down(monkeypatch):
    _patch_gov(monkeypatch, down=True)
    assert not run("7_gouvernance.py").exception


# ---------- Démo ----------
def _patch_demo(monkeypatch, enabled, running=True):
    from app.data import demo_actions
    if enabled:
        monkeypatch.setenv("ENABLE_DEMO_ACTIONS", "1")
    else:
        monkeypatch.delenv("ENABLE_DEMO_ACTIONS", raising=False)
    monkeypatch.setattr(demo_actions, "container_running", lambda: running)
    calls = []

    class P:
        returncode = 0
        stdout = ""
        stderr = ""
    monkeypatch.setattr(demo_actions.subprocess, "run", lambda argv, **kw: calls.append(list(argv)) or P())
    monkeypatch.setattr(postgres, "fetch_alerts", lambda *a, **k: live(alerts()))
    demo_actions._pending.clear()
    demo_actions._state.update(running=False, finished=False, returncode=None, injected_at=None, symbol=None, tail="")
    return calls


def test_demo_disabled_by_default(monkeypatch):
    calls = _patch_demo(monkeypatch, enabled=False)
    at = run("8_demo.py")
    assert not at.exception
    assert all(b.disabled for b in at.button) and calls == []
    assert "ENABLE_DEMO_ACTIONS" in " ".join(e.value for group in (at.markdown, at.info, at.warning) for e in group)
    labels = " ".join(m.label for m in at.metric).lower()
    assert "fenêtres comparées" in labels and "écart relatif max" in labels   # preuve de réconciliation affichée


def test_demo_two_step_flow(monkeypatch):
    calls = _patch_demo(monkeypatch, enabled=True)
    at = run("8_demo.py")
    assert not at.exception and calls == []
    at.button(key="demo_prepare").click().run()
    assert calls == [] and not at.exception          # étape 1 : rien n'est lancé
    at.button(key="demo_confirm").click().run()
    assert any(c[:3] == ["docker", "exec", "cs-binance-ingestor"] for c in calls)
    n = len(calls)
    at.run()
    assert len(calls) == n                           # un rerun ne relance pas la démo


def test_demo_container_down_blocks(monkeypatch):
    calls = _patch_demo(monkeypatch, enabled=True, running=False)
    at = run("8_demo.py")
    assert not at.exception and calls == []
    assert any("cs-binance-ingestor" in w.value for w in at.warning)
