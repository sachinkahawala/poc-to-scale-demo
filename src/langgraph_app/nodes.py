"""LangGraph adapters around the shared case-triage nodes.

Each workflow node becomes a StateGraph node function. The function gathers
the node's typed input from upstream outputs, runs it through the common
execute loop (intent -> run -> outcome), and merges the result back into
graph state. `review` is the exception: it calls LangGraph's `interrupt()`,
which is the framework's way of parking the run.
"""

from __future__ import annotations

from typing import Annotated, Any, TypedDict

from langchain_core.runnables import RunnableConfig
from langgraph.types import RetryPolicy, interrupt
from opentelemetry import trace
from pydantic import BaseModel

from common.case_triage import build_input
from common.executor import execute_node
from common.nodes import OUTPUT_MODELS, CaseInput, TransientError
from common.scenarios import Scenario
from common.state import StateStore
from common.tracing import log
from common.workflow_loader import NodeDef, Workflow


def _merge(a: dict[str, Any], b: dict[str, Any]) -> dict[str, Any]:
    return {**a, **b}


class TriageState(TypedDict):
    case: dict[str, Any]
    outputs: Annotated[dict[str, Any], _merge]


def _run_id(config: RunnableConfig) -> str:
    # A replay executes on a fresh LangGraph thread but stays the same logical
    # run, so the run id travels separately from the thread id.
    configurable = config["configurable"]  # type: ignore[index]
    return configurable.get("run_id") or configurable["thread_id"]


def parse_outputs(workflow: Workflow, outputs: dict[str, Any]) -> dict[str, BaseModel]:
    parsed: dict[str, BaseModel] = {}
    for node_id, value in outputs.items():
        out_name = workflow.node(node_id).out
        if out_name and out_name in OUTPUT_MODELS:
            parsed[node_id] = OUTPUT_MODELS[out_name].model_validate(value)
    return parsed


def retry_policy_for(node_def: NodeDef) -> RetryPolicy | None:
    """workflow.yaml's `retry` key, expressed as LangGraph's native policy."""
    if node_def.retry.max <= 1:
        return None
    return RetryPolicy(
        max_attempts=node_def.retry.max,
        retry_on=TransientError,
        initial_interval=0.5,
        backoff_factor=2.0,
        max_interval=10.0,
        jitter=node_def.retry.backoff == "jitter",
    )


def make_node_fn(
    node_def: NodeDef,
    nodes: dict[str, object],
    workflow: Workflow,
    state_store: StateStore,
    scenario: Scenario,
    tracer: trace.Tracer,
):
    if node_def.kind == "human":
        return _make_review_fn(node_def, workflow, state_store)

    async def fn(state: TriageState, config: RunnableConfig) -> dict[str, Any]:
        case = CaseInput.model_validate(state["case"])
        inp = build_input(node_def.id, case, parse_outputs(workflow, state["outputs"]))
        out = await execute_node(
            node_def,
            nodes[node_def.id],
            inp,
            run_id=_run_id(config),
            state=state_store,
            scenario=scenario,
            tracer=tracer,
        )
        return {"outputs": {node_def.id: out.model_dump()}}

    fn.__name__ = node_def.id
    return fn


def _make_review_fn(node_def: NodeDef, workflow: Workflow, state_store: StateStore):
    async def review_fn(state: TriageState, config: RunnableConfig) -> dict[str, Any]:
        run_id = _run_id(config)
        decision = state["outputs"]["decide"]
        # interrupt() parks the run here. On the first pass it raises and the
        # graph checkpoint records that this node is waiting; when somebody
        # resumes the thread with Command(resume=<ReviewOutcome dict>), the call
        # returns that value and execution continues as if nothing happened.
        resolution = interrupt(
            {"queue": node_def.queue, "sla_hours": node_def.sla_hours, "decision": decision}
        )
        attempt = await state_store.next_attempt(run_id, node_def.id)
        key = f"{run_id}:{node_def.id}:{attempt}"
        await state_store.write_intent(run_id, node_def.id, attempt, key, decision)
        await state_store.write_outcome(run_id, node_def.id, attempt, dict(resolution))
        log("wake", node=node_def.id, approved=resolution.get("approved"),
            reviewer=resolution.get("reviewer", ""))
        return {"outputs": {node_def.id: dict(resolution)}}

    review_fn.__name__ = node_def.id
    return review_fn
