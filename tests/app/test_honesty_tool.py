import pandas as pd

from app.tools.check_honesty import DOC_CLAIMS, compare_runs, doc_claim_mismatches


def test_compare_detects_divergence():
    shown = pd.DataFrame([{"run_id": "r1", "m.pr_auc": 0.5680, "m.test_real_precision": 0.1311}])
    raw = {"r1": {"pr_auc": 0.567959, "test_real_precision": 0.131148}}
    assert compare_runs(shown, raw) == []
    raw_bad = {"r1": {"pr_auc": 0.60, "test_real_precision": 0.131148}}
    assert compare_runs(shown, raw_bad) == [("r1", "pr_auc", 0.5680, 0.60)]


def test_compare_ignores_nan_on_both_sides():
    shown = pd.DataFrame([{"run_id": "r1", "m.pr_auc": float("nan")}])
    assert compare_runs(shown, {"r1": {}}) == []


def test_compare_flags_metric_missing_from_source():
    shown = pd.DataFrame([{"run_id": "r1", "m.pr_auc": 0.5}])
    assert compare_runs(shown, {"r1": {}}) == [("r1", "pr_auc", 0.5, None)]


def test_doc_claims_match_when_values_equal():
    runs = {"8ca0d4511a13421491007d261326c70a": {"pr_auc": 0.567959, "test_real_precision": 0.131148}}
    claims = [c for c in DOC_CLAIMS if c[0].startswith("8ca0d451") and c[1] in ("pr_auc", "test_real_precision")]
    assert claims and doc_claim_mismatches(runs, claims) == []
    runs["8ca0d4511a13421491007d261326c70a"]["pr_auc"] = 0.9
    assert doc_claim_mismatches(runs, claims)
