"""The POC pattern, faithfully: one process owns the graph, the state, and the
call stack. In-memory state store, in-memory checkpointer, model calls inline.

It works - and the constraints are doing the work. Kill it mid-run
(`demo run crash-mid-effect --variant poc`) and the run is simply gone,
because the state lived in this process. That asymmetry against the prod
variant is the demo.

Human review is the one place the POC has to cheat: with no durable state, the
process must stay alive while it waits. It parks on LangGraph's interrupt()
and serves a throwaway /review endpoint until `demo approve <token>` arrives.
"""

from __future__ import annotations

import uuid

from langgraph.checkpoint.memory import MemorySaver
from langgraph.types import Command

from common.executor import InjectedRunFailure, compensate_run
from common.llm_gateway import LLMGateway
from common.nodes import PermanentError, TransientError
from common.review_http import wait_for_review
from common.scenarios import Scenario
from common.state import InMemoryStateStore, Run, StateStore
from common.tracing import log, setup_tracing
from common.workflow_loader import Workflow
from langgraph_app.graph import build_graph


async def run_poc(workflow: Workflow, scenario: Scenario, framework: str = "langgraph"):
    """Run one scenario start to finish in a single process.
    Returns (state_store, run_id, status) so the caller can render the trace."""
    state: StateStore = InMemoryStateStore()
    await state.setup()
    gateway = LLMGateway.from_env()
    tracer = setup_tracing(f"demo-poc-{framework}")
    graph, nodes = build_graph(
        workflow, gateway=gateway, state_store=state, scenario=scenario,
        tracer=tracer, checkpointer=MemorySaver(),
    )

    run_id = f"run-{uuid.uuid4().hex[:10]}"
    await state.create_run(
        Run(
            run_id=run_id, workflow_id=workflow.id, workflow_version=workflow.version,
            framework=framework, variant="poc", scenario=scenario.name,
            status="running", input=scenario.input.model_dump(),
        )
    )
    log("run", run_id=run_id, workflow=f"{workflow.id}@v{workflow.version}",
        scenario=scenario.name, framework=framework, variant="poc")

    config = {"configurable": {"thread_id": run_id, "run_id": run_id}}
    graph_input: dict | Command = {"case": scenario.input.model_dump(), "outputs": {}}

    with tracer.start_as_current_span(f"run:{workflow.id}"):
        while True:
            try:
                result = await graph.ainvoke(graph_input, config)
            except InjectedRunFailure as e:
                await compensate_run(workflow, nodes, run_id=run_id, state=state,
                                     reason=str(e))
                await state.set_run_status(run_id, "compensated", str(e))
                return state, run_id, "compensated"
            except (TransientError, PermanentError) as e:
                await state.set_run_status(run_id, "failed", str(e))
                log("error", run_id=run_id, status="failed", error=str(e))
                return state, run_id, "failed"

            interrupts = result.get("__interrupt__")
            if not interrupts:
                break
            value = interrupts[0].value if isinstance(interrupts[0].value, dict) else {}
            token = await state.record_review(run_id, "review", value)
            await state.set_run_status(run_id, "parked")
            log("parked", run_id=run_id, node="review", review_token=token,
                note=f"POC keeps the process alive - approve with: demo approve {token}")
            resolution = await wait_for_review(state, token)
            await state.set_run_status(run_id, "running")
            graph_input = Command(resume=resolution)

    await state.set_run_status(run_id, "completed")
    log("run", run_id=run_id, status="completed")
    return state, run_id, "completed"
