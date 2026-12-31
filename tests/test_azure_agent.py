"""Agent loop and approval step against a scripted client: no Azure, no Databricks."""

import json
import sys
from pathlib import Path
from types import SimpleNamespace as NS

import pytest

sys.path.insert(0, str(Path(__file__).parents[1] / "azure_agent"))

from agent import TOOLS, draft_follow_up, review, run_agent  # noqa: E402


def client(*responses):
    sent, queue = [], list(responses)

    def create(**kw):
        sent.append(kw)
        return queue.pop(0)

    return NS(responses=NS(create=create)), sent


def call(name, **args):
    return NS(id="r1", output=[NS(type="function_call", name=name, arguments=json.dumps(args), call_id="c1")])


DONE = NS(id="r2", output=[NS(type="message")], output_text="done")


def test_tool_result_is_returned_to_the_agent_and_traced():
    c, sent = client(call("ask_payments_data", question="q"), DONE)
    out = run_agent(c, "hi", {"ask_payments_data": lambda question: {"rows": [["7"]]}})
    assert out["answer"] == "done" and out["trace"][0]["result"] == {"rows": [["7"]]}
    assert sent[1]["previous_response_id"] == "r1"
    assert json.loads(sent[1]["input"][0]["output"]) == {"rows": [["7"]]}


def test_tool_failure_and_unknown_tool_reach_the_agent_as_errors():
    def broken(question):
        raise TimeoutError

    c, sent = client(call("ask_payments_data", question="q"), call("approve_draft"), DONE)
    run_agent(c, "hi", {"ask_payments_data": broken})
    assert json.loads(sent[1]["input"][0]["output"]) == {"error": "TimeoutError"}
    assert json.loads(sent[2]["input"][0]["output"]) == {"error": "KeyError"}


def test_endless_tool_calls_are_stopped():
    c, _ = client(*[call("ask_payments_data", question="q")] * 20)
    with pytest.raises(RuntimeError):
        run_agent(c, "hi", {"ask_payments_data": lambda question: {}})


def test_only_a_human_command_approves_and_only_once(tmp_path):
    d = draft_follow_up("ops", "s", "b", folder=tmp_path)
    assert d["status"] == "pending_approval"
    assert not any("approve" in t["name"] for t in TOOLS)
    assert review(d["id"], True, folder=tmp_path)["status"] == "approved"
    with pytest.raises(ValueError):
        review(d["id"], False, folder=tmp_path)
