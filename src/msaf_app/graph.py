"""Build a Microsoft Agent Framework workflow from workflow.yaml.

The same definition the LangGraph variant loads, expressed in MSAF terms:
nodes become Executors, edges become add_edge/add_fan_in_edges, guards become
edge conditions, and the human node parks via ctx.request_info().

Two ergonomic differences from LangGraph worth noticing (both documented in
docs/LANGGRAPH_VS_MSAF.md):

  - MSAF's fan-in waits for *every* source, so an optional branch (enrich runs
    only for incidents) must still deliver: the executor evaluates its
    incoming guard itself and forwards the state untouched when skipped.
  - There is no per-node retry primitive, so the retry policy from
    workflow.yaml is applied by the executor wrapper, not the framework.
"""

# No `from __future__ import annotations` here: agent-framework introspects
# handler signatures at decoration time and needs real (non-string) annotations.
import asyncio
from typing import Any

from agent_framework import (
    Executor,
    WorkflowBuilder,
    WorkflowContext,
    handler,
    response_handler,
)
from opentelemetry import trace
from pydantic import BaseModel

from common.case_triage import build_input, build_nodes
from common.executor import execute_node
from common.llm_gateway import LLMGateway
from common.nodes import OUTPUT_MODELS, CaseInput, TransientError
from common.scenarios import Scenario
from common.state import StateStore
from common.tracing import log
from common.workflow_loader import NodeDef, Workflow, eval_guard


def _parse_outputs(workflow: Workflow, outputs: dict[str, Any]) -> dict[str, BaseModel]:
    parsed: dict[str, BaseModel] = {}
    for node_id, value in outputs.items():
        out_name = workflow.node(node_id).out
        if out_name and out_name in OUTPUT_MODELS:
            parsed[node_id] = OUTPUT_MODELS[out_name].model_validate(value)
    return parsed


class NodeExecutor(Executor):
    """One workflow node as an MSAF executor, run through the common
    intent/outcome execute loop."""

    def __init__(
        self,
        node_def: NodeDef,
        node: object,
        workflow: Workflow,
        state_store: StateStore,
        scenario: Scenario,
        tracer: trace.Tracer,
        skip_when: tuple[str, str] | None = None,
    ) -> None:
        super().__init__(id=node_def.id)
        self.node_def = node_def
        self.node = node
        self.workflow = workflow
        self.state_store = state_store
        self.scenario = scenario
        self.tracer = tracer
        self.skip_when = skip_when
        self.terminal = not workflow.successors(node_def.id)

    @handler
    async def on_state(self, msg: dict, ctx: WorkflowContext[dict, dict]) -> None:
        await self._advance(msg, ctx)

    @handler
    async def on_join(self, msgs: list[dict], ctx: WorkflowContext[dict, dict]) -> None:
        # Fan-in: merge the outputs carried by each branch.
        merged = {**msgs[0], "outputs": {}}
        for m in msgs:
            merged["outputs"].update(m["outputs"])
        await self._advance(merged, ctx)

    async def _advance(self, state: dict, ctx: WorkflowContext[dict, dict]) -> None:
        if self.skip_when is not None:
            source, expr = self.skip_when
            if not eval_guard(expr, state["outputs"].get(source, {})):
                log("short-circuit", node=self.node_def.id,
                    note=f"guard {expr!r} false - branch skipped, state forwarded")
                await self._emit(state, ctx)
                return

        case = CaseInput.model_validate(state["case"])
        inp = build_input(self.node_def.id, case, _parse_outputs(self.workflow,
                                                                 state["outputs"]))
        # MSAF has no node-level retry policy; workflow.yaml's is applied here.
        tries = 0
        while True:
            tries += 1
            try:
                out = await execute_node(
                    self.node_def, self.node, inp,
                    run_id=state["run_id"], state=self.state_store,
                    scenario=self.scenario, tracer=self.tracer,
                )
                break
            except TransientError:
                if tries >= self.node_def.retry.max:
                    raise
                await asyncio.sleep(self.node_def.retry.delay(tries + 1))

        await self._emit(
            {**state, "outputs": {**state["outputs"], self.node_def.id: out.model_dump()}},
            ctx,
        )

    async def _emit(self, state: dict, ctx: WorkflowContext[dict, dict]) -> None:
        if self.terminal:
            await ctx.yield_output(state)
        else:
            await ctx.send_message(state)


class ReviewExecutor(Executor):
    """The human node: ctx.request_info() parks the run; the response handler
    picks it back up when the resume arrives (same process or, with checkpoint
    storage, a different worker entirely)."""

    def __init__(self, node_def: NodeDef, workflow: Workflow,
                 state_store: StateStore) -> None:
        super().__init__(id=node_def.id)
        self.node_def = node_def
        self.state_store = state_store

    @handler
    async def park(self, msg: dict, ctx: WorkflowContext[dict]) -> None:
        await ctx.request_info(
            {
                "state": msg,
                "queue": self.node_def.queue,
                "sla_hours": self.node_def.sla_hours,
                "decision": msg["outputs"]["decide"],
            },
            dict,
        )

    @response_handler
    async def resume(self, original: dict, response: dict,
                     ctx: WorkflowContext[dict]) -> None:
        state = original["state"]
        run_id = state["run_id"]
        resolution = dict(response)
        attempt = await self.state_store.next_attempt(run_id, self.node_def.id)
        key = f"{run_id}:{self.node_def.id}:{attempt}"
        await self.state_store.write_intent(run_id, self.node_def.id, attempt, key,
                                            state["outputs"]["decide"])
        await self.state_store.write_outcome(run_id, self.node_def.id, attempt, resolution)
        log("wake", node=self.node_def.id, approved=resolution.get("approved"),
            reviewer=resolution.get("reviewer", ""))
        await ctx.send_message(
            {**state, "outputs": {**state["outputs"], self.node_def.id: resolution}}
        )


def build_workflow(
    workflow: Workflow,
    *,
    gateway: LLMGateway,
    state_store: StateStore,
    scenario: Scenario,
    tracer: trace.Tracer,
    checkpoint_storage=None,
    name: str = "run",
):
    models = {n.id: n.model for n in workflow.nodes if n.model}
    nodes = build_nodes(gateway, state_store, scenario, models)

    fan_in_edges = [e for e in workflow.edges if len(e.from_) > 1]
    fan_in_sources = {src for e in fan_in_edges for src in e.from_}
    guarded_into = {e.to: (e.from_[0], e.when) for e in workflow.edges
                    if e.when and len(e.from_) == 1 and e.to in fan_in_sources}

    executors: dict[str, Executor] = {}
    for node_def in workflow.nodes:
        if node_def.kind == "human":
            executors[node_def.id] = ReviewExecutor(node_def, workflow, state_store)
        else:
            executors[node_def.id] = NodeExecutor(
                node_def, nodes[node_def.id], workflow, state_store, scenario,
                tracer, skip_when=guarded_into.get(node_def.id),
            )

    builder = WorkflowBuilder(start_executor=executors[workflow.entry.id],
                              checkpoint_storage=checkpoint_storage, name=name)
    for edge in fan_in_edges:
        builder.add_fan_in_edges([executors[s] for s in edge.from_],
                                 executors[edge.to])
    for edge in workflow.edges:
        if len(edge.from_) > 1:
            continue
        source, to = edge.from_[0], edge.to
        if edge.when and to not in fan_in_sources:
            builder.add_edge(executors[source], executors[to],
                             condition=_make_condition(source, edge.when))
        else:
            # Unguarded - or guarded into a fan-in source, where the guard is
            # evaluated inside the target executor (see skip_when above).
            builder.add_edge(executors[source], executors[to])
    return builder.build(), nodes


def _make_condition(source: str, when: str):
    def condition(msg: Any) -> bool:
        if not isinstance(msg, dict):
            return False
        return eval_guard(when, msg.get("outputs", {}).get(source, {}))

    return condition
