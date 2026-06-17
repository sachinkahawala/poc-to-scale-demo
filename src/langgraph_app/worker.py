"""The stateless worker: pop a task, advance the run, write state, ack.

This is the post's execute loop running inside LangGraph's runtime. The
checkpointer persists the graph's position between supersteps; the common
executor (called by every node function) persists intent and outcome around
every touch of the outside world. A worker that dies mid-run never acks, the
queue redelivers, and the next worker resumes from the last checkpoint -
where the recorded intents make the retry idempotent.
"""

from __future__ import annotations

import asyncio

from langgraph.types import Command

from common.config import make_broker, make_state_store
from common.executor import InjectedRunFailure, compensate_run
from common.llm_gateway import LLMGateway
from common.nodes import PermanentError, TransientError
from common.queue import Broker, Task
from common.scenarios import Scenario, empty_scenario, load_scenario
from common.state import StateStore
from common.tracing import log, setup_tracing
from common.workflow_loader import Workflow, load_workflow
from langgraph_app.checkpoint import make_checkpointer
from langgraph_app.graph import build_graph

MAX_DELIVERIES = 5


async def handle_task(
    task: Task,
    *,
    state: StateStore,
    broker: Broker,
    gateway: LLMGateway,
    workflow: Workflow,
    checkpointer,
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
    graph, nodes = build_graph(
        workflow, gateway=gateway, state_store=state, scenario=scenario,
        tracer=tracer, checkpointer=checkpointer,
    )
    thread = task.data.get("thread", run.run_id)
    config = {"configurable": {"thread_id": thread, "run_id": run.run_id}}

    snapshot = await graph.aget_state(config)
    fresh = not snapshot.values and not snapshot.next
    graph_input: Command | dict | None
    if "resume" in task.data:
        graph_input = Command(resume=task.data["resume"])
    elif fresh:
        graph_input = {"case": run.input, "outputs": {}}
    else:
        # A checkpoint exists and we're not resuming a review: this is a
        # redelivery after a crash. Re-enter the graph where it left off.
        log("retry", run_id=run.run_id, delivery=task.delivery_count,
            note="resuming from checkpoint after redelivery")
        graph_input = None

    with tracer.start_as_current_span(f"run:{workflow.id}") as span:
        span.set_attribute("workflow.run_id", run.run_id)
        try:
            result = await graph.ainvoke(graph_input, config)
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
            # The per-node retry policy is exhausted; back off at the queue level.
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

    interrupts = result.get("__interrupt__")
    if interrupts:
        existing = await state.pending_review(run.run_id)
        if existing is not None:
            token = existing.token
        else:
            payload = {"thread": thread, "interrupt": _interrupt_value(interrupts)}
            token = await state.record_review(run.run_id, "review", payload)
        await state.set_run_status(run.run_id, "parked")
        log("parked", run_id=run.run_id, node="review", review_token=token,
            note=f"approve with: demo approve {token}")
    else:
        await state.set_run_status(run.run_id, "completed")
        log("run", run_id=run.run_id, status="completed")
    await broker.ack(task)


def _scenario_for(name: str) -> Scenario:
    try:
        return load_scenario(name)
    except FileNotFoundError:
        return empty_scenario(name)


def _interrupt_value(interrupts) -> dict:
    value = interrupts[0].value if interrupts else {}
    return value if isinstance(value, dict) else {"value": str(value)}


async def worker_loop(*, drain: bool = False, framework: str = "langgraph") -> int:
    """Pop and handle tasks until stopped (or, with drain=True, until the
    queue stays empty). Returns the number of tasks handled."""
    state = make_state_store("prod")
    broker = make_broker("prod")
    await state.setup()
    await broker.setup()
    gateway = LLMGateway.from_env()
    workflow = load_workflow()
    tracer = setup_tracing(f"demo-worker-{framework}")
    handled = 0
    idle_polls = 0
    log("run", component="worker", framework=framework,
        mode="drain" if drain else "loop")
    try:
        async with make_checkpointer() as checkpointer:
            while True:
                task = await broker.pop(timeout=3.0)
                if task is None:
                    idle_polls += 1
                    if drain:
                        pending = await _pending(broker)
                        if pending == 0:
                            break
                        if idle_polls % 3 == 1:
                            log("retry", note=(
                                f"{pending} task(s) pending but locked - waiting for a "
                                "visibility lock to expire (at-least-once redelivery)"
                            ))
                    continue
                idle_polls = 0
                handled += 1
                await handle_task(
                    task, state=state, broker=broker, gateway=gateway,
                    workflow=workflow, checkpointer=checkpointer, tracer=tracer,
                )
    finally:
        await broker.close()
        await state.close()
    return handled


async def _pending(broker: Broker) -> int:
    pending = getattr(broker, "pending", None)
    if pending is None:
        return 0  # Service Bus: no cheap local count; drain mode is best-effort
    return await pending()


def main() -> None:
    import argparse

    parser = argparse.ArgumentParser(description="demo worker")
    parser.add_argument("--drain", action="store_true")
    parser.add_argument("--framework", default="langgraph")
    args = parser.parse_args()
    asyncio.run(worker_loop(drain=args.drain, framework=args.framework))


if __name__ == "__main__":
    main()
