"""Placement en couches d'un graphe de lignage (chemin le plus long depuis les sources) ; tolère les cycles."""
from typing import Dict, Iterable, Sequence, Tuple


def layer_nodes(nodes: Iterable[str], edges: Sequence[Tuple[str, str]]) -> Dict[str, int]:
    nodes = list(nodes)
    level = {n: 0 for n in nodes}
    for _ in range(len(nodes)):  # au plus n passes : borne les cycles
        changed = False
        for a, b in edges:
            if a in level and b in level and level[b] < level[a] + 1 and level[a] + 1 < len(nodes):
                level[b] = level[a] + 1
                changed = True
        if not changed:
            break
    return level
