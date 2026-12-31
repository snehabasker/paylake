"""Execution match: does Genie's result contain the reference result? Extra columns and any row order are fine."""

from __future__ import annotations

from itertools import product


def _norm(v):
    if v is None:
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return str(v).strip().lower()


def _same(a, b) -> bool:
    if isinstance(a, float) and isinstance(b, float):
        return abs(a - b) <= 0.011  # rounding to cents only
    return a == b


def _rows_match(want: list[tuple], got: list[tuple]) -> bool:
    left = list(got)
    for w in want:
        hit = next((i for i, g in enumerate(left) if all(_same(x, y) for x, y in zip(w, g, strict=True))), None)
        if hit is None:
            return False
        left.pop(hit)
    return True


def matches(expected: list[list], actual: list[list], measure_only: bool = False) -> bool:
    """measure_only: compare just the last expected column (labels such as true/'Weekend' may differ)."""
    if not expected or len(expected) != len(actual):
        return False
    exp = [[_norm(v) for v in (r[-1:] if measure_only else r)] for r in expected]
    act = [[_norm(v) for v in r] for r in actual]
    candidates = []
    for c in range(len(exp[0])):
        fits = [k for k in range(len(act[0])) if _rows_match([(r[c],) for r in exp], [(r[k],) for r in act])]
        if not fits:
            return False
        candidates.append(fits)
    return any(len(set(cols)) == len(cols) and _rows_match([tuple(r) for r in exp],
                                                           [tuple(r[k] for k in cols) for r in act])
               for cols in product(*candidates))
