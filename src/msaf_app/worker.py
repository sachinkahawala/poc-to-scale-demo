"""The stateless worker, MSAF flavour. Same contract as the LangGraph worker:
pop "advance run r", advance it, write state, ack - never ack what you didn't
finish. MSAF checkpoints persist the workflow's position between supersteps;
the common execute loop's intent/outcome records make retries idempotent even
if those checkpoints are gone."""

from __future__ import annotations

import asyncio

from common.config import make_broker, make_state_store
from common.executor import InjectedRunFailure, compensate_run
from common.llm_gateway import LLMGateway
from common.nodes import PermanentError, TransientError
from common.queue import Broker, Task
from common.scenarios import Scenario, empty_scenario, load_scenario
from common.state import StateStore
from common.tracing import log, setup_tracing
from common.workflow_loader import Workflow, load_workflow
from msaf_app.checkpoint import latest_checkpoint_id, make_checkpoint_storage
from msaf_app.graph import build_workflow

MAX_DELIVERIES = 5


async def handle_task(
    task: Task,
    *,
    state: StateStore,
    broker: Broker,
    gateway: LLMGateway,
    workflow: Workflow,
    storage,
    tracer,
) -> None:
    run = await state.get_run(task.run_id)
    if run is None:
        await broker.dead_letter(task, "unknown run")
        return
    if run.status in ("completed", "failed", "compensated"):
        await broker.ack(task)
        return

    scenario = _scenario_for(run.scenario)
    thread = task.data.get("thread", run.run_id)
    wf, nodes = build_workflow(
        workflow, gateway=gateway, state_store=state, scenario=scenario,
        tracer=tracer, checkpoint_storage=storage, name=thread,
    )

    checkpoint_id = await latest_checkpoint_id(storage, thread)
    run_kwargs: dict = {}
    message = None
    if "resume" in task.data and task.data.get("request_id"):
        run_kwargs = {"responses": {task.data["request_id"]: task.data["resume"]},
                      "checkpoint_id": checkpoint_id}
    elif checkpoint_id is None:
        message = {"run_id": run.run_id, "case": run.input, "outputs": {}}
    else:
        log("retry", run_id=run.run_id, delivery=task.delivery_count,
            note="resuming from checkpoint after redelivery")
        run_kwargs = {"checkpoint_id": checkpoint_id}

    with tracer.start_as_current_span(f"run:{workflow.id}") as span:
        span.set_attribute("workflow.run_id", run.run_id)
        try:
            result = await wf.run(message, **run_kwargs)
        except InjectedRunFailure as e:
            compensated = await compensate_run(
                workflow, nodes, run_id=run.run_id, state=state, reason=str(e)
            )
            await state.set_run_status(run.run_id, "compensated", str(e))
            log("run", run_id=run.run_id, status="compensated",
                rolled_back=",".join(compensated))
            await broker.ack(task)
            return
        except TransientError as e:
            if task.delivery_count >= MAX_DELIVERIES:
                await state.set_run_status(run.run_id, "failed", str(e))
                await broker.dead_letter(task, f"max deliveries: {e}")
                log("error", run_id=run.run_id, status="dead-lettered", error=str(e))
                return
            delay = min(2.0 ** task.delivery_count, 30.0)
            log("retry", run_id=run.run_id, delivery=task.delivery_count,
                delay=f"{delay:.0f}s", error=str(e))
            await broker.retry(task, delay)
            return
        except PermanentError as e:
            await state.set_run_status(run.run_id, "failed", str(e))
            await broker.dead_letter(task, str(e))
            log("error", run_id=run.run_id, status="failed", error=str(e))
            return

    requests = result.get_request_info_events()
    if requests:
        existing = await state.pending_review(run.run_id)
        if existing is not None:
            token = existing.token
        else:
            request = requests[0]
            payload = {
                "thread": thread,
                "request_id": request.request_id,
                "interrupt": {k: v for k, v in (request.data or {}).items()
                              if k != "state"},
            }
            token = await state.record_review(run.run_id, "review", payload)
        await state.set_run_status(run.run_id, "parked")
        log("parked", run_id=run.run_id, node="review", review_token=token,
            note=f"approve with: demo approve {token} --framework msaf")
    else:
        await state.set_run_status(run.run_id, "completed")
        log("run", run_id=run.run_id, status="completed")
    await broker.ack(task)


def _scenario_for(name: str) -> Scenario:
    try:
        return load_scenario(name)
    except FileNotFoundError:
        return empty_scenario(name)


async def worker_loop(*, drain: bool = False, framework: str = "msaf") -> int:
    state = make_state_store("prod")
    broker = make_broker("prod")
    await state.setup()
    await broker.setup()
    gateway = LLMGateway.from_env()
    workflow = load_workflow()
    tracer = setup_tracing(f"demo-worker-{framework}")
    storage = make_checkpoint_storage()
    handled = 0
    idle_polls = 0
    log("run", component="worker", framework=framework,
        mode="drain" if drain else "loop")
    try:
        while True:
            task = await broker.pop(timeout=3.0)
            if task is None:
                idle_polls += 1
                if drain:
                    pending = getattr(broker, "pending", None)
                    if pending is None or await pending() == 0:
                        break
                    if idle_polls % 3 == 1:
                        log("retry", note=(
                            "task(s) pending but locked - waiting for a visibility "
                            "lock to expire (at-least-once redelivery)"
                        ))
                continue
            idle_polls = 0
            handled += 1
            await handle_task(
                task, state=state, broker=broker, gateway=gateway,
                workflow=workflow, storage=storage, tracer=tracer,
            )
    finally:
        await broker.close()
        await state.close()
    return handled


def main() -> None:
    import argparse

    parser = argparse.ArgumentParser(description="demo worker (msaf)")
    parser.add_argument("--drain", action="store_true")
    parser.add_argument("--framework", default="msaf")
    args = parser.parse_args()
    asyncio.run(worker_loop(drain=args.drain, framework=args.framework))


if __name__ == "__main__":
    main()
