import math

import pytest

from app.data.risk import classify


@pytest.mark.parametrize("score,z,buy,r5,expected", [
    (0.1, 0.5, 0.5, 0.0, "Vert"),
    (0.5, 0.5, 0.5, 0.0, "Orange"),
    (0.69, 0.5, 0.5, 0.0, "Orange"),
    (0.7, 0.5, 0.5, 0.0, "Rouge"),
    (0.2, 3.5, 0.8, 0.0, "Orange"),     # règle seule, rendement 5 min insuffisant
    (0.2, 3.5, 0.8, 0.031, "Rouge"),    # règle + return_5m > 0,03
    (0.2, 3.0, 0.8, 0.05, "Vert"),      # z > 3 strict
])
def test_classify_matches_speed_layer_rules(score, z, buy, r5, expected):
    assert classify(score, z, buy, r5) == expected


def test_classify_missing_values_is_none_not_vert():
    assert classify(math.nan, math.nan, math.nan, math.nan) is None
    assert classify(None, None, None, None) is None
