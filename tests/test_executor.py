"""The execute loop's three load-bearing behaviours, isolated from any
framework: idempotent short-circuit, crash recovery via dangling intent,
and compensation of landed effects."""

import pytest

from common.case_triage import CRM, HandoffNode, build_nodes
from common.executor import compensate_run, execute_node
from common.llm_gateway import LLMGateway
from common.nodes import HandoffInput, HandoffOutput
from common.scenarios import Scenario, empty_scenario
from common.state import InMemoryStateStore
from common.tracing import setup_tracing
from common.workflow_loader import load_workflow


@pytest.fixture
def workflow():
    return load_workflow()


@pytest.fixture
async def state():
    s = InMemoryStateStore()
    await s.setup()
    return s


@pytest.fixture
def tracer():
    return setup_tracing("tests")


def _handoff_input():
    return HandoffInput(case_id="CASE-1", action="escalate", summary="s", refs=[])


async def test_det_node_short_circuits_on_same_input(workflow, state, tracer):
    scenario = empty_scenario()
    nodes = build_nodes(LLMGateway(client=None), state, scenario,
                        {"enrich": "gpt-4o", "decide": "gpt-4o-mini"})
    node_def = workflow.node("classify")

    first = await execute_node(node_def, nodes["classify"], scenario.input,
                               run_id="r1", state=state, scenario=scenario, tracer=tracer)
    second = await execute_node(node_def, nodes["classify"], scenario.input,
                                run_id="r1", state=state, scenario=scenario, tracer=tracer)
    assert first == second
    # the second call did not create a new attempt
    assert len(await state.attempts("r1")) == 1


async def test_effect_recovery_adopts_landed_effect(workflow, state, tracer):
    scenario = empty_scenario()
    crm = CRM(state)
    node = HandoffNode(crm, scenario)
    node_def = workflow.node("handoff")
    inp = _handoff_input()

    # Simulate the crash: intent written, effect landed, no outcome recorded.
    key = "handoff:r1:handoff:1"
    await state.write_intent("r1", "handoff", 1, key, inp.model_dump())
    landed = await crm.create_case(inp.model_dump(), run_id="r1", request_id=key)

    out = await execute_node(node_def, node, inp, run_id="r1", state=state,
                             scenario=scenario, tracer=tracer)
    assert isinstance(out, HandoffOutput)
    assert out.case_id == landed.external_id  # adopted, not re-created
    assert out.recovered_from_attempt == 1
    # exactly one case in the outbox - the effect did not fire twice
    assert len(await state.list_outbox("r1")) == 1


async def test_fresh_effect_executes_normally(workflow, state, tracer):
    scenario = empty_scenario()
    node = HandoffNode(CRM(state), scenario)
    out = await execute_node(workflow.node("handoff"), node, _handoff_input(),
                             run_id="r1", state=state, scenario=scenario, tracer=tracer)
    assert out.recovered_from_attempt is None
    assert len(await state.list_outbox("r1")) == 1


async def test_compensation_cancels_landed_effects(workflow, state, tracer):
    scenario = Scenario.model_validate({
        "name": "comp", "input": empty_scenario().input.model_dump(),
        "faults": {"handoff": {"fail_run_after": True}},
    })
    nodes = build_nodes(LLMGateway(client=None), state, scenario,
                        {"enrich": "gpt-4o", "decide": "gpt-4o-mini"})
    from common.executor import InjectedRunFailure

    with pytest.raises(InjectedRunFailure):
        await execute_node(workflow.node("handoff"), nodes["handoff"], _handoff_input(),
                           run_id="r1", state=state, scenario=scenario, tracer=tracer)

    compensated = await compensate_run(workflow, nodes, run_id="r1", state=state,
                                       reason="test rollback")
    assert compensated == ["handoff"]
    outbox = await state.list_outbox("r1")
    assert outbox[0].cancelled and outbox[0].cancel_reason == "workflow rolled back"
    # the compensation itself is visible in the trace
    comp_attempts = [a for a in await state.attempts("r1")
                     if a.node_id == "handoff:compensate"]
    assert len(comp_attempts) == 1 and comp_attempts[0].outcome is not None
