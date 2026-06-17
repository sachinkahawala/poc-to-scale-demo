"""The `demo` CLI: every claim in the post as a runnable subcommand.

    demo run <scenario>            start a run (spawns a real worker process)
    demo submit <scenario>         submit a run to a running scheduler
    demo worker --drain            run a worker until the queue is empty
    demo scheduler                 run the scheduler HTTP service
    demo approve <token>           resolve a parked human review
    demo replay <run_id> --from n  re-run from a node with recorded inputs
    demo trace <run_id>            the trace tree, intent/outcome per attempt
    demo inspect <run_id>          raw state-store dump
    demo runs                      recent runs
"""

from __future__ import annotations

import asyncio
import os
import sys
import time

import httpx
import typer

from cli.views import console, render_inspect, render_runs, render_trace
from common.config import make_broker, make_state_store, scheduler_url
from common.queue import BrokerDependencyError
from common.scenarios import load_scenario
from common.tracing import log
from common.workflow_loader import load_workflow

app = typer.Typer(no_args_is_help=True, add_completion=False, rich_markup_mode="rich")

WORKER_MODULES = {"langgraph": "langgraph_app.worker", "msaf": "msaf_app.worker"}
DEFAULT_FRAMEWORK = os.environ.get("DEMO_FRAMEWORK", "langgraph")
TERMINAL = ("completed", "failed", "compensated")


@app.command()
def run(
    scenario_name: str = typer.Argument(..., metavar="SCENARIO"),
    framework: str = typer.Option(DEFAULT_FRAMEWORK, "--framework", "-f", help="langgraph | msaf"),
    variant: str = typer.Option(None, "--variant", help="poc | prod (default: scenario's)"),
) -> None:
    """Run a scenario. Prod variant uses real scheduler+worker semantics:
    the run is submitted to the queue and a separate worker process drains it."""
    scenario = load_scenario(scenario_name)
    chosen = variant or scenario.variant
    if scenario.description:
        console.print(f"[dim]{scenario.description}[/dim]")
    if chosen == "poc":
        asyncio.run(_run_poc(scenario, framework))
    else:
        raise typer.Exit(asyncio.run(_run_prod(scenario, framework)))


@app.command()
def submit(
    scenario_name: str = typer.Argument(..., metavar="SCENARIO"),
    framework: str = typer.Option(DEFAULT_FRAMEWORK, "--framework", "-f", help="langgraph | msaf"),
) -> None:
    """Submit a run to the scheduler HTTP service and print the run id.

    This is mostly for Azure smoke tests: the CLI job runs inside the Container
    Apps environment, so it can reach the scheduler's internal ingress.
    """
    response = httpx.post(
        f"{scheduler_url()}/runs",
        json={"scenario": scenario_name, "framework": framework},
        timeout=10,
    )
    response.raise_for_status()
    body = response.json()
    console.print(f"[green]submitted[/green] {body['run_id']} via {scheduler_url()}")


async def _run_poc(scenario, framework: str) -> None:
    workflow = load_workflow()
    if framework == "langgraph":
        from langgraph_app.poc import run_poc
    else:
        from msaf_app.poc import run_poc  # type: ignore[no-redef]
    state, run_id, status = await run_poc(workflow, scenario, framework)
    console.print()
    await render_trace(state, run_id, workflow)
    await state.close()
    if status == "failed":
        raise typer.Exit(1)


async def _run_prod(scenario, framework: str) -> int:
    workflow = load_workflow()
    state = make_state_store("prod")
    broker = make_broker("prod")
    await state.setup()
    try:
        try:
            await broker.setup()
        except BrokerDependencyError as exc:
            console.print(f"[red]{exc}[/red]")
            return 1

        if framework == "langgraph":
            from langgraph_app.scheduler import submit_run
        else:
            from msaf_app.scheduler import submit_run  # type: ignore[no-redef]
        run_id = await submit_run(state, broker, workflow, scenario,
                                  framework=framework, variant="prod")

        worker = await asyncio.create_subprocess_exec(
            sys.executable, "-m", WORKER_MODULES[framework], "--drain",
            "--framework", framework,
        )
        exit_code = 0
        crashed = False
        try:
            while True:
                run = await state.get_run(run_id)
                if run and run.status in TERMINAL + ("parked",):
                    break
                if worker.returncode is not None:
                    crashed = worker.returncode != 0
                    break
                await asyncio.sleep(0.3)
        finally:
            if worker.returncode is None and not crashed:
                await asyncio.wait_for(worker.wait(), timeout=60)

        run = await state.get_run(run_id)
        console.print()
        if crashed:
            console.print(
                f"[bold red]worker process died (exit {worker.returncode}) "
                f"with run {run_id} in flight.[/bold red]\n"
                "The run is not lost: the state store holds an intent without an "
                "outcome, and the unacked task will be redelivered when its "
                "visibility lock expires.\n"
                f"Finish it with: [bold]demo worker --drain --framework {framework}[/bold]\n"
                f"Then inspect:   [bold]demo trace {run_id}[/bold]"
            )
            exit_code = 1
        await render_trace(state, run_id, workflow)
        if run and run.status == "failed":
            exit_code = 1
        return exit_code
    finally:
        await broker.close()
        await state.close()


@app.command()
def worker(
    drain: bool = typer.Option(False, "--drain", help="exit once the queue is empty"),
    framework: str = typer.Option(DEFAULT_FRAMEWORK, "--framework", "-f"),
) -> None:
    """Run a stateless worker against the configured queue and state store."""
    if framework == "langgraph":
        from langgraph_app.worker import worker_loop
    else:
        from msaf_app.worker import worker_loop  # type: ignore[no-redef]
    asyncio.run(worker_loop(drain=drain, framework=framework))


@app.command()
def scheduler(
    port: int = typer.Option(8400, "--port"),
    framework: str = typer.Option(DEFAULT_FRAMEWORK, "--framework", "-f"),
) -> None:
    """Run the scheduler HTTP service (POST /runs, POST /review)."""
    if framework == "langgraph":
        from langgraph_app.scheduler import serve
    else:
        from msaf_app.scheduler import serve  # type: ignore[no-redef]
    asyncio.run(serve(port=port, framework=framework))


@app.command()
def approve(
    token: str,
    reject: bool = typer.Option(False, "--reject", help="reject instead of approving"),
    reviewer: str = typer.Option("cli", "--reviewer"),
    note: str = typer.Option("", "--note"),
    framework: str = typer.Option(DEFAULT_FRAMEWORK, "--framework", "-f"),
) -> None:
    """Resolve a parked human review. Posts to the scheduler's /review endpoint;
    if no scheduler is running, performs the same wake directly and drains."""
    payload = {"token": token, "approved": not reject, "reviewer": reviewer, "note": note}
    from common.review_http import POC_REVIEW_PORT

    for url, where in (
        (f"{scheduler_url()}/review", "scheduler"),
        (f"http://127.0.0.1:{POC_REVIEW_PORT}/review", "parked POC process"),
    ):
        try:
            response = httpx.post(url, json=payload, timeout=5)
        except httpx.ConnectError:
            continue
        if response.status_code == 404:
            continue  # endpoint alive but doesn't know this token; try the next
        response.raise_for_status()
        console.print(f"[green]review {token} resolved via {where}[/green] ({url})")
        return
    console.print(
        "[dim]no scheduler reachable - waking the run directly "
        "(same code path the /review endpoint runs)[/dim]"
    )
    raise typer.Exit(asyncio.run(_approve_direct(payload, framework)))


async def _approve_direct(payload: dict, framework: str) -> int:
    workflow = load_workflow()
    state = make_state_store("prod")
    broker = make_broker("prod")
    await state.setup()
    await broker.setup()
    if framework == "langgraph":
        from langgraph_app.scheduler import wake
        from langgraph_app.worker import worker_loop
    else:
        from msaf_app.scheduler import wake  # type: ignore[no-redef]
        from msaf_app.worker import worker_loop  # type: ignore[no-redef]
    try:
        run_id = await wake(
            state, broker, payload["token"], approved=payload["approved"],
            reviewer=payload["reviewer"], note=payload["note"],
        )
    except KeyError:
        console.print(f"[red]no pending review with token {payload['token']}[/red]")
        return 1
    finally:
        await broker.close()
        await state.close()
    await worker_loop(drain=True, framework=framework)
    state = make_state_store("prod")
    await state.setup()
    await render_trace(state, run_id, workflow)
    await state.close()
    return 0


@app.command()
def replay(
    run_id: str,
    from_node: str = typer.Option(..., "--from", help="node id to replay from"),
    framework: str = typer.Option(DEFAULT_FRAMEWORK, "--framework", "-f"),
) -> None:
    """Replay a run from a node: void outcomes from that node forward,
    re-enqueue, and let the worker re-walk the graph. Nodes before the replay
    point short-circuit on their recorded outcomes."""
    raise typer.Exit(asyncio.run(_replay(run_id, from_node, framework)))


async def _replay(run_id: str, from_node: str, framework: str) -> int:
    from common.queue import Task

    workflow = load_workflow()
    workflow.node(from_node)  # KeyError early if the node id is wrong
    state = make_state_store("prod")
    broker = make_broker("prod")
    await state.setup()
    await broker.setup()
    run = await state.get_run(run_id)
    if run is None:
        console.print(f"[red]no run {run_id}[/red]")
        return 1
    cleared_nodes = workflow.descendants(from_node)
    cleared = await state.clear_from(run_id, cleared_nodes)
    await state.set_run_status(run_id, "running")
    # A fresh LangGraph thread, same logical run: pre-replay nodes short-circuit
    # on their input-hash keys, voided nodes execute again.
    thread = f"{run_id}/replay-{int(time.time())}"
    await broker.enqueue(Task(run_id=run_id, action="advance",
                              data={"thread": thread}))
    log("run", run_id=run_id, action="replay", from_node=from_node,
        voided_attempts=cleared, nodes=",".join(sorted(cleared_nodes)))
    await broker.close()
    await state.close()

    if framework == "langgraph":
        from langgraph_app.worker import worker_loop
    else:
        from msaf_app.worker import worker_loop  # type: ignore[no-redef]
    await worker_loop(drain=True, framework=framework)

    state = make_state_store("prod")
    await state.setup()
    console.print()
    await render_trace(state, run_id, workflow)
    run = await state.get_run(run_id)
    await state.close()
    return 1 if run and run.status == "failed" else 0


@app.command()
def trace(run_id: str) -> None:
    """Print the trace tree: every node, every attempt, intent/outcome status."""
    asyncio.run(_with_state(render_trace, run_id, load_workflow()))


@app.command()
def inspect(run_id: str) -> None:
    """Raw state-store dump for a run."""
    asyncio.run(_with_state(render_inspect, run_id))


@app.command()
def runs() -> None:
    """List recent runs."""
    asyncio.run(_with_state(render_runs))


async def _with_state(fn, *args) -> None:
    state = make_state_store("prod")
    await state.setup()
    try:
        await fn(state, *args)
    finally:
        await state.close()


def main() -> None:
    app()


if __name__ == "__main__":
    main()
