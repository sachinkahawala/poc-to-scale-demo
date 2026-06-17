"""Render a run the way the post draws it: a tree whose shape is the graph.

`demo trace` is the local equivalent of the Application Insights span tree -
same names, same structure, because span names are node ids and the workflow
definition is the schema for the trace.
"""

from __future__ import annotations

from rich.console import Console
from rich.table import Table
from rich.tree import Tree

from common.state import NodeAttempt, StateStore
from common.workflow_loader import Workflow

console = Console(highlight=False)

_STATUS_STYLE = {
    "completed": "bold green",
    "running": "yellow",
    "parked": "bold cyan",
    "failed": "bold red",
    "compensated": "bold magenta",
}


def _attempt_line(a: NodeAttempt) -> str:
    if a.voided:
        return f"[dim]attempt {a.attempt}: voided by replay[/dim]"
    if a.outcome is not None:
        if a.recovered_from:
            return (
                f"[bold green]attempt {a.attempt}: recovered[/bold green] "
                f"[dim](adopted the effect recorded by attempt {a.recovered_from}; "
                "did not re-fire)[/dim]"
            )
        return f"[green]attempt {a.attempt}: ok[/green]"
    if a.error is not None:
        return f"[magenta]attempt {a.attempt}: retried[/magenta] [dim]({a.error})[/dim]"
    return (
        f"[red]attempt {a.attempt}: intent written, no outcome[/red] "
        "[dim](in flight - or a crash scar)[/dim]"
    )


async def render_trace(state: StateStore, run_id: str, workflow: Workflow) -> None:
    run = await state.get_run(run_id)
    if run is None:
        console.print(f"[red]no run {run_id}[/red]")
        return
    attempts = await state.attempts(run_id)
    by_node: dict[str, list[NodeAttempt]] = {}
    for a in attempts:
        by_node.setdefault(a.node_id, []).append(a)

    status_style = _STATUS_STYLE.get(run.status, "white")
    root = Tree(
        f"[bold]{run.run_id}[/bold]  {run.workflow_id}@v{run.workflow_version}  "
        f"scenario={run.scenario}  {run.framework}/{run.variant}  "
        f"[{status_style}]{run.status}[/{status_style}]"
        + (f"  [red]{run.error}[/red]" if run.error else "")
    )

    branches: dict[str, Tree] = {}
    for node_id in workflow.topo_order():
        node_def = workflow.node(node_id)
        parents = [p for p in workflow.parents(node_id) if p in branches]
        parent_tree = branches[parents[0]] if parents else root
        node_attempts = by_node.pop(node_id, [])
        label = f"[bold]{node_id}[/bold] [dim]({node_def.kind})[/dim]"
        if not node_attempts:
            branch = parent_tree.add(f"{label} [dim]not reached[/dim]")
        else:
            branch = parent_tree.add(label)
            for a in node_attempts:
                branch.add(_attempt_line(a))
            # compensations recorded as "<node>:compensate"
            for comp in by_node.pop(f"{node_id}:compensate", []):
                comp_branch = branch.add(
                    f"[bold magenta]compensate[/bold magenta] [dim]"
                    f"({node_def.compensate})[/dim]"
                )
                comp_branch.add(_attempt_line(comp))
        branches[node_id] = branch

    console.print(root)

    review = await state.pending_review(run_id)
    if review is not None:
        console.print(
            f"  [cyan]review pending[/cyan]  token=[bold]{review.token}[/bold]  "
            f"queue={review.payload.get('interrupt', {}).get('queue', '-')}  "
            f"-> demo approve {review.token}"
        )

    outbox = await state.list_outbox(run_id)
    if outbox:
        table = Table(title="outbox (the demo CRM)", title_justify="left")
        for col in ("operation", "request_id", "external_id", "status"):
            table.add_column(col)
        for row in outbox:
            table.add_row(
                row.operation, row.request_id, row.external_id,
                f"[magenta]cancelled ({row.cancel_reason})[/magenta]"
                if row.cancelled else "[green]delivered[/green]",
            )
        console.print(table)


async def render_inspect(state: StateStore, run_id: str) -> None:
    run = await state.get_run(run_id)
    if run is None:
        console.print(f"[red]no run {run_id}[/red]")
        return
    console.print("[bold]run[/bold]", run.__dict__)
    for a in await state.attempts(run_id):
        console.print("[bold]attempt[/bold]", a.__dict__)
    review = await state.pending_review(run_id)
    if review:
        console.print("[bold]review[/bold]", review.__dict__)
    for row in await state.list_outbox(run_id):
        console.print("[bold]outbox[/bold]", row.__dict__)


async def render_runs(state: StateStore, limit: int = 15) -> None:
    table = Table(title="recent runs", title_justify="left")
    for col in ("run_id", "scenario", "framework", "variant", "status", "created"):
        table.add_column(col)
    for run in await state.list_runs(limit):
        style = _STATUS_STYLE.get(run.status, "white")
        table.add_row(
            run.run_id, run.scenario, run.framework, run.variant,
            f"[{style}]{run.status}[/{style}]", run.created_at[:19],
        )
    console.print(table)
