"""Genie definition and scorer: pure Python, no Spark and no workspace."""

import json
import sys
from pathlib import Path

GENIE = Path(__file__).parents[1] / "genie"
sys.path.insert(0, str(GENIE))

from score import matches  # noqa: E402
from space import EXAMPLES, build  # noqa: E402

QUESTIONS = json.loads((GENIE / "questions.json").read_text(encoding="utf-8"))


def test_examples_do_not_leak_benchmark_questions():
    assert not {q for q, _ in EXAMPLES} & {q["question"] for q in QUESTIONS}
    assert len({q["id"] for q in QUESTIONS}) == 20


def test_space_lists_are_sorted_and_bare_has_no_help():
    s = build("c.gold", curated=True)
    for items in (s["instructions"]["example_question_sqls"], s["instructions"]["join_specs"]):
        assert [i["id"] for i in items] == sorted(i["id"] for i in items)
    ids = [t["identifier"] for t in s["data_sources"]["tables"]]
    assert ids == sorted(ids)
    assert "instructions" not in build("c.gold", curated=False)


def test_scorer_accepts_reordering_and_extra_columns():
    assert matches([["pos", "10.50"], ["web", "3"]], [["x", "3.0", "WEB"], ["y", "10.5", "pos"]])


def test_scorer_rejects_wrong_values_pairings_and_row_counts():
    assert not matches([["10.50"]], [["10.60"]])
    assert not matches([["pos", "1"], ["web", "2"]], [["pos", "2"], ["web", "1"]])
    assert not matches([["1"]], [["1"], ["2"]])
    assert not matches([["1"]], [])
