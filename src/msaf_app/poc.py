"""The POC pattern on Microsoft Agent Framework: one process, in-memory
state, in-memory checkpoints, model calls inline. Mirrors langgraph_app/poc.py
- same cheats, same fragility, different framework."""

from __future__ import annotations

import uuid

from agent_framework import InMemoryCheckpointStorage

from common.executor import InjectedRunFailure, compensate_run
from common.llm_gateway import LLMGateway
from common.nodes import PermanentError, TransientError
from common.review_http import wait_for_review
from common.scenarios import Scenario
from common.state import InMemoryStateStore, Run, StateStore
from common.tracing import log, setup_tracing
from common.workflow_loader import Workflow
from msaf_app.graph import build_workflow


async def run_poc(workflow: Workflow, scenario: Scenario, framework: str = "msaf"):
    """Run one scenario start to finish in a single process.
    Returns (state_store, run_id, status) so the caller can render the trace."""
    state: StateStore = InMemoryStateStore()
    await state.setup()
    gateway = LLMGateway.from_env()
    tracer = setup_tracing(f"demo-poc-{framework}")

    run_id = f"run-{uuid.uuid4().hex[:10]}"
    storage = InMemoryCheckpointStorage()
    wf, nodes = build_workflow(
        workflow, gateway=gateway, state_store=state, scenario=scenario,
        tracer=tracer, checkpoint_storage=storage, name=run_id,
    )
    await state.create_run(
        Run(
            run_id=run_id, workflow_id=workflow.id, workflow_version=workflow.version,
            framework=framework, variant="poc", scenario=scenario.name,
            status="running", input=scenario.input.model_dump(),
        )
    )
    log("run", run_id=run_id, workflow=f"{workflow.id}@v{workflow.version}",
        scenario=scenario.name, framework=framework, variant="poc")

    message: dict | None = {"run_id": run_id, "case": scenario.input.model_dump(),
                            "outputs": {}}
    responses: dict | None = None

    with tracer.start_as_current_span(f"run:{workflow.id}"):
        while True:
            try:
                result = await wf.run(message, responses=responses)
            except InjectedRunFailure as e:
                await compensate_run(workflow, nodes, run_id=run_id, state=state,
                                     reason=str(e))
                await state.set_run_status(run_id, "compensated", str(e))
                return state, run_id, "compensated"
            except (TransientError, PermanentError) as e:
                await state.set_run_status(run_id, "failed", str(e))
                log("error", run_id=run_id, status="failed", error=str(e))
                return state, run_id, "failed"

            requests = result.get_request_info_events()
            if not requests:
                break
            request = requests[0]
            token = await state.record_review(
                run_id, "review",
                {"request_id": request.request_id,
                 "interrupt": {k: v for k, v in (request.data or {}).items()
                               if k != "state"}},
            )
            await state.set_run_status(run_id, "parked")
            log("parked", run_id=run_id, node="review", review_token=token,
                note=f"POC keeps the process alive - approve with: demo approve {token}")
            resolution = await wait_for_review(state, token)
            await state.set_run_status(run_id, "running")
            message, responses = None, {request.request_id: resolution}

    await state.set_run_status(run_id, "completed")
    log("run", run_id=run_id, status="completed")
    return state, run_id, "completed"
