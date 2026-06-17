"""workflow.yaml parses into the typed model and the graph helpers behave."""

import pytest

from common.workflow_loader import eval_guard, load_workflow


@pytest.fixture(scope="module")
def workflow():
    return load_workflow()


def test_nodes_and_kinds(workflow):
    assert workflow.id == "case-triage" and workflow.version == 3
    kinds = {n.id: n.kind for n in workflow.nodes}
    assert kinds == {
        "classify": "det", "enrich": "llm", "fetch_refs": "det",
        "decide": "llm", "review": "human", "handoff": "effect",
    }
    assert workflow.node("handoff").compensate == "crm.cancel_case"
    assert workflow.node("enrich").retry.max == 4
    assert workflow.node("enrich").retry.backoff == "jitter"


def test_entry_and_topo(workflow):
    assert workflow.entry.id == "classify"
    order = workflow.topo_order()
    assert order.index("classify") < order.index("enrich") < order.index("decide")
    assert order.index("decide") < order.index("review") < order.index("handoff")


def test_descendants_for_replay(workflow):
    assert workflow.descendants("decide") == {"decide", "review", "handoff"}
    assert workflow.descendants("handoff") == {"handoff"}


def test_join_parents(workflow):
    assert set(workflow.parents("decide")) == {"enrich", "fetch_refs"}


def test_guards(workflow):
    assert eval_guard("category == 'incident'", {"category": "incident"})
    assert not eval_guard("category == 'incident'", {"category": "question"})
    assert eval_guard("confidence < 0.8", {"confidence": 0.6})
    assert not eval_guard("confidence < 0.8", {"confidence": 0.95})
    assert eval_guard("approved", {"approved": True})
    assert not eval_guard("approved", {"approved": False})


def test_guard_rejects_arbitrary_code():
    with pytest.raises(ValueError):
        eval_guard("__import__('os').system('true')", {})
    with pytest.raises(ValueError):
        eval_guard("confidence + 1 < 2", {"confidence": 0})


def test_retry_backoff_delays(workflow):
    exp = workflow.node("classify").retry
    assert exp.delay(1) == 1.0 and exp.delay(2) == 2.0 and exp.delay(3) == 4.0
    none = workflow.node("review").retry
    assert none.delay(5) == 0.0
