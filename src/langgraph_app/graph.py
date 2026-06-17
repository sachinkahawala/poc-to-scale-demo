"""Build a LangGraph StateGraph from workflow.yaml.

Nothing in here is specific to case-triage: nodes, edges, guards, joins, and
retry policies all come from the definition. This is the 'definition is data,
runtime is separate' claim with LangGraph as the runtime.
"""

from __future__ import annotations

from langgraph.graph import END, START, StateGraph
from opentelemetry import trace

from common.case_triage import build_nodes
from common.llm_gateway import LLMGateway
from common.scenarios import Scenario
from common.state import StateStore
from common.workflow_loader import Workflow, eval_guard
from langgraph_app.nodes import TriageState, make_node_fn, retry_policy_for


def llm_models(workflow: Workflow) -> dict[str, str]:
    return {n.id: n.model for n in workflow.nodes if n.model}


def build_graph(
    workflow: Workflow,
    *,
    gateway: LLMGateway,
    state_store: StateStore,
    scenario: Scenario,
    tracer: trace.Tracer,
    checkpointer=None,
):
    nodes = build_nodes(gateway, state_store, scenario, llm_models(workflow))
    g: StateGraph = StateGraph(TriageState)

    for node_def in workflow.nodes:
        g.add_node(
            node_def.id,
            make_node_fn(node_def, nodes, workflow, state_store, scenario, tracer),
            retry_policy=retry_policy_for(node_def),
            # A node with several parents (the post's join) must wait for every
            # active branch; defer=True is LangGraph's join semantics.
            defer=len(workflow.parents(node_def.id)) > 1,
        )

    g.add_edge(START, workflow.entry.id)
    for node_def in workflow.nodes:
        successors = workflow.successors(node_def.id)
        if not successors:
            g.add_edge(node_def.id, END)
        elif all(when is None for _, when in successors):
            for to, _ in successors:
                g.add_edge(node_def.id, to)
        else:
            g.add_conditional_edges(
                node_def.id,
                _make_router(node_def.id, successors),
                [to for to, _ in successors] + [END],
            )
    return g.compile(checkpointer=checkpointer), nodes


def _make_router(node_id: str, successors: list[tuple[str, str | None]]):
    def route(state: TriageState):
        output = state["outputs"][node_id]
        targets = [to for to, when in successors if when is None or eval_guard(when, output)]
        return targets or END

    return route
