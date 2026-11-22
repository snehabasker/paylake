"""The generator is the ground truth for every other test, so it must be deterministic and self-consistent."""

import hashlib
import json
from datetime import date
from pathlib import Path

from paylake.generate import GenConfig, generate

CFG = GenConfig(start=date(2026, 10, 1), days=3, customers=80, merchants=20, payments_per_day=150, seed=1)


def _digest(root: Path) -> str:
    h = hashlib.sha256()
    for p in sorted(root.rglob("*")):
        if p.is_file():
            h.update(p.relative_to(root).as_posix().encode())
            h.update(p.read_bytes())
    return h.hexdigest()


def test_same_seed_same_bytes(tmp_path):
    generate(CFG, tmp_path / "a")
    generate(CFG, tmp_path / "b")
    assert _digest(tmp_path / "a") == _digest(tmp_path / "b")


def test_manifest_matches_files(tmp_path):
    manifests = generate(CFG, tmp_path)
    for m in manifests:
        bd = m["batch_date"]
        lines = (tmp_path / "payment_events" / f"batch_date={bd}" / "payment_events.jsonl").read_text().splitlines()
        pe = m["payment_events"]
        assert len(lines) == pe["lines"]
        expected = (pe["valid_new"] + sum(pe["quarantine"].values()) + pe["duplicates_in_batch"]
                    + pe["duplicates_from_previous_batch"])
        assert len(lines) == expected
        malformed = 0
        for ln in lines:
            try:
                json.loads(ln)
            except json.JSONDecodeError:
                malformed += 1
        assert malformed == pe["quarantine"]["malformed_json"]
        assert (tmp_path / "_ready" / bd).exists()


def test_first_batch_has_no_cross_batch_duplicates(tmp_path):
    m = generate(CFG, tmp_path)
    assert m[0]["payment_events"]["duplicates_from_previous_batch"] == 0
    assert m[1]["payment_events"]["duplicates_from_previous_batch"] > 0
