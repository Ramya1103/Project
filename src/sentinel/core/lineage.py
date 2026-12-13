"""Lineage graph used for impact analysis ("what breaks downstream if this dataset is bad?")."""
from __future__ import annotations

from collections import deque


def downstream_impact(lineage: dict[str, list[str]], dataset: str) -> list[str]:
    """All transitive downstream assets, breadth-first, cycle-safe."""
    seen: set[str] = set()
    order: list[str] = []
    queue = deque(lineage.get(dataset, []))
    while queue:
        node = queue.popleft()
        if node in seen or node == dataset:
            continue
        seen.add(node)
        order.append(node)
        queue.extend(lineage.get(node, []))
    return order


def upstream_sources(lineage: dict[str, list[str]], dataset: str) -> list[str]:
    reverse: dict[str, list[str]] = {}
    for up, downs in lineage.items():
        for d in downs:
            reverse.setdefault(d, []).append(up)
    return downstream_impact(reverse, dataset)
