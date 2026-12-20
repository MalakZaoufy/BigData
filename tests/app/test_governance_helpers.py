from pathlib import Path

from app.data.lineage_layout import layer_nodes
from app.data.rbac_doc import parse_rbac_matrix

ROOT = Path(__file__).resolve().parents[2]


def test_rbac_matrix_parsed_from_doc():
    df = parse_rbac_matrix(ROOT / "docs" / "governance_rgpd_rbac.md")
    assert list(df.columns) == ["Service / Couche", "admin", "data_engineer", "compliance_analyst"]
    assert len(df) == 8
    assert "**" not in df.to_string()
    row = df[df["Service / Couche"].str.contains("compliance_db")].iloc[0]
    assert "ACCÈS REFUSÉ" in row["compliance_analyst"]


def test_rbac_missing_doc_gives_empty(tmp_path):
    assert parse_rbac_matrix(tmp_path / "absent.md").empty


def test_layering_orders_sources_before_targets():
    levels = layer_nodes(["a", "b", "c", "d"], [("a", "b"), ("b", "c"), ("a", "c")])
    assert levels["a"] < levels["b"] < levels["c"] and levels["d"] == 0


def test_layering_survives_cycles():
    levels = layer_nodes(["a", "b"], [("a", "b"), ("b", "a")])
    assert set(levels) == {"a", "b"}
