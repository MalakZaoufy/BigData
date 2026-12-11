"""Fonctions pures de surveillance (sans Spark) : statuts, PSI, découpage en classes. Testées dans tests/test_observability.py."""
import math

OK, WARN, CRIT, NO_DATA = "OK", "WARN", "CRIT", "NO_DATA"
EPS = 1e-4          # plancher des proportions : évite log(0) dans le PSI


def classify(value, warn, crit, higher_is_worse=True):
    """Statut d'une mesure : NO_DATA si la valeur est absente, sinon CRIT / WARN / OK.

    higher_is_worse=True : WARN si valeur >= warn, CRIT si valeur >= crit (délais, retards, PSI).
    higher_is_worse=False : seuils planchers, WARN si valeur < warn, CRIT si valeur < crit (couverture des symboles).
    """
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return NO_DATA
    if higher_is_worse:
        return CRIT if value >= crit else WARN if value >= warn else OK
    return CRIT if value < crit else WARN if value < warn else OK


def worst(statuses):
    """Pire statut d'une liste (CRIT > WARN > NO_DATA > OK) ; NO_DATA seul ne masque jamais un WARN ou un CRIT."""
    order = {OK: 0, NO_DATA: 1, WARN: 2, CRIT: 3}
    return max(statuses, key=lambda s: order[s]) if statuses else NO_DATA


def make_splits(quantile_values):
    """Bornes de classes à partir de quantiles de référence : doublons supprimés, bornes infinies ajoutées aux extrémités."""
    inner = sorted({float(q) for q in quantile_values if q is not None and not math.isnan(q)})
    return [-math.inf] + inner + [math.inf]


def proportions(counts):
    """Proportions d'une liste d'effectifs ; liste de zéros si l'effectif total est nul."""
    total = float(sum(counts))
    return [c / total for c in counts] if total > 0 else [0.0 for _ in counts]


def psi(expected, actual):
    """Population Stability Index entre deux distributions en proportions (même nombre de classes).

    < 0,1 stable ; 0,1 à 0,25 dérive modérée ; > 0,25 dérive forte (repères usuels du scoring de crédit).
    """
    if len(expected) != len(actual):
        raise ValueError("les deux distributions doivent avoir le même nombre de classes")
    total = 0.0
    for e, a in zip(expected, actual):
        e, a = max(e, EPS), max(a, EPS)
        total += (a - e) * math.log(a / e)
    return total
