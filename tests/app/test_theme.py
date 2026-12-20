from app.ui.theme import COLORS, RISK_STYLE


def test_risk_style_covers_levels():
    assert set(RISK_STYLE) == {"Vert", "Orange", "Rouge"}
    for color, label in RISK_STYLE.values():
        assert color.startswith("#") and label.strip()


def test_risk_label_is_not_color_only():
    for level, (_, label) in RISK_STYLE.items():
        assert level in label


def test_palette_has_single_accent():
    assert {"bg", "panel", "accent", "text", "muted", "ok", "warn", "crit", "vert", "orange", "rouge"} <= set(COLORS)
