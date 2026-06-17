"""The scheduler: the only piece that knows runs exist.

It accepts triggers, writes the run record, and puts an "advance run r" task
on the queue. It never executes nodes - workers do that. It also owns the
/review endpoint: review completion is an event that wakes a parked run by
enqueuing a resume task.

The scheduler is framework-agnostic by design - tasks say "advance run r",
and only workers know what advancing means. Each variant ships it as its own
deployable ({langgraph,msaf}_app/scheduler.py pin the defaults); the CLI
calls the same functions in-process for single-command local runs.
"""

from __future__ import annotations

import uuid

from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Route

from common.queue import Broker, Task
from common.scenarios import Scenario
from common.state import Run, StateStore
from common.tracing import log
from common.workflow_loader import Workflow


async def submit_run(
    state: StateStore,
    broker: Broker,
    workflow: Workflow,
    scenario: Scenario,
    *,
    framework: str,
    variant: str = "prod",
) -> str:
    run_id = f"run-{uuid.uuid4().hex[:10]}"
    await state.create_run(
        Run(
            run_id=run_id,
            workflow_id=workflow.id,
            workflow_version=workflow.version,
            framework=framework,
            variant=variant,
            scenario=scenario.name,
            status="running",
            input=scenario.input.model_dump(),
        )
    )
    await broker.enqueue(Task(run_id=run_id, action="advance"))
    log("run", run_id=run_id, workflow=f"{workflow.id}@v{workflow.version}",
        scenario=scenario.name, framework=framework, variant=variant)
    return run_id


async def wake(
    state: StateStore,
    broker: Broker,
    token: str,
    *,
    approved: bool,
    reviewer: str = "cli",
    note: str = "",
) -> str:
    """Resolve a pending review and wake the parked run with a resume task."""
    review = await state.wake_review(token, approved, reviewer, note)
    resolution = {"approved": approved, "reviewer": reviewer, "note": note}
    data = {"resume": resolution, "thread": review.payload.get("thread", review.run_id)}
    if "request_id" in review.payload:  # MSAF correlates resumes by request id
        data["request_id"] = review.payload["request_id"]
    await state.set_run_status(review.run_id, "running")
    await broker.enqueue(Task(run_id=review.run_id, action="advance", data=data))
    log("wake", run_id=review.run_id, token=token, approved=approved)
    return review.run_id


def build_app(state: StateStore, broker: Broker, workflow: Workflow,
              framework: str = "langgraph") -> Starlette:
    async def post_run(request: Request) -> JSONResponse:
        from common.scenarios import empty_scenario, load_scenario

        body = await request.json()
        scenario = (
            load_scenario(body["scenario"]) if body.get("scenario") else empty_scenario()
        )
        run_id = await submit_run(
            state, broker, workflow, scenario,
            framework=body.get("framework", framework),
        )
        return JSONResponse({"run_id": run_id}, status_code=202)

    async def post_review(request: Request) -> JSONResponse:
        body = await request.json()
        try:
            run_id = await wake(
                state, broker, body["token"],
                approved=bool(body.get("approved", True)),
                reviewer=body.get("reviewer", "api"),
                note=body.get("note", ""),
            )
        except KeyError:
            return JSONResponse({"error": "unknown token"}, status_code=404)
        except ValueError as e:
            return JSONResponse({"error": str(e)}, status_code=409)
        return JSONResponse({"run_id": run_id})

    async def get_run(request: Request) -> JSONResponse:
        run = await state.get_run(request.path_params["run_id"])
        if run is None:
            return JSONResponse({"error": "not found"}, status_code=404)
        return JSONResponse(
            {"run_id": run.run_id, "status": run.status, "scenario": run.scenario,
             "error": run.error}
        )

    async def health(_: Request) -> JSONResponse:
        return JSONResponse({"ok": True})

    return Starlette(routes=[
        Route("/runs", post_run, methods=["POST"]),
        Route("/runs/{run_id}", get_run, methods=["GET"]),
        Route("/review", post_review, methods=["POST"]),
        Route("/health", health, methods=["GET"]),
    ])


async def serve(host: str = "0.0.0.0", port: int = 8400, framework: str = "langgraph") -> None:
    import uvicorn

    from common.config import make_broker, make_state_store
    from common.workflow_loader import load_workflow

    state = make_state_store("prod")
    broker = make_broker("prod")
    await state.setup()
    await broker.setup()
    app = build_app(state, broker, load_workflow(), framework)
    log("run", component="scheduler", listening=f"http://{host}:{port}")
    server = uvicorn.Server(uvicorn.Config(app, host=host, port=port, log_level="warning"))
    try:
        await server.serve()
    finally:
        await broker.close()
        await state.close()
