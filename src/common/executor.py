"""The execute loop from the post, with the crash-recovery arm spelled out.

    if outcome := await state.outcome(key): short-circuit
    await state.write_intent(key, inp)
    out = await node.run(inp, ctx)
    await state.write_outcome(key, out)

Both framework workers run their nodes through `execute_node`. What differs
per framework is everything around it: graph traversal, checkpointing,
interrupts, and retry wiring. Keeping the loop in one place is what makes the
LangGraph/MSAF comparison honest - they're compared on orchestration, not on
subtly divergent copies of the durability logic.
"""

from __future__ import annotations

from opentelemetry import trace
from pydantic import BaseModel

from common.nodes import Context, PermanentError
from common.scenarios import Scenario
from common.state import StateStore
from common.tracing import log
from common.workflow_loader import NodeDef, Workflow


class InjectedRunFailure(PermanentError):
    """Raised after a node's outcome lands when the scenario says the run fails
    downstream - the trigger for compensations."""


async def execute_node(
    node_def: NodeDef,
    node: object,
    inp: BaseModel,
    *,
    run_id: str,
    state: StateStore,
    scenario: Scenario,
    tracer: trace.Tracer,
) -> BaseModel:
    attempt = await state.next_attempt(run_id, node_def.id)
    ctx = Context(
        run_id=run_id,
        node_id=node_def.id,
        attempt=attempt,
        trace_id=f"{run_id}:{node_def.id}",
    )
    key = node.idempotency_key(inp, ctx)  # type: ignore[attr-defined]

    with tracer.start_as_current_span(node_def.id) as span:
        span.set_attribute("workflow.run_id", run_id)
        span.set_attribute("workflow.node.kind", node_def.kind)
        span.set_attribute("workflow.node.attempt", attempt)

        # Already finished this exact piece of work? Return the recorded outcome.
        # (For det/llm nodes the key is an input hash, so this is also what makes
        # replayed runs skip the nodes before the replay point.)
        if existing := await state.outcome(run_id, node_def.id, key):
            log("short-circuit", node=node_def.id, key=key,
                note=f"outcome recorded at attempt {existing.attempt}")
            span.set_attribute("workflow.node.short_circuit", True)
            return _parse_outcome(node_def, existing.outcome or {})

        # Effect nodes get the crash-recovery arm: a previous attempt that wrote
        # intent but no outcome may have touched the world. Ask the world first.
        if node_def.kind == "effect":
            prior = await state.dangling_intent(run_id, node_def.id)
            if prior is not None and hasattr(node, "recover"):
                await state.write_intent(run_id, node_def.id, attempt, key, inp.model_dump())
                log("intent", node=node_def.id, attempt=attempt, key=key,
                    note=f"found dangling intent from attempt {prior.attempt}")
                recovered = await node.recover(prior.key, inp, ctx)  # type: ignore[attr-defined]
                if recovered is not None:
                    out_dict = recovered.model_dump()
                    out_dict["recovered_from_attempt"] = prior.attempt
                    await state.write_outcome(
                        run_id, node_def.id, attempt, out_dict, recovered_from=prior.attempt
                    )
                    log("recovered", node=node_def.id, attempt=attempt,
                        note=f"effect already landed (intent attempt {prior.attempt}); "
                             "outcome adopted, effect not re-fired")
                    span.set_attribute("workflow.node.recovered", True)
                    return _parse_outcome(node_def, out_dict)

        # Record the intent before we touch the outside world.
        await state.write_intent(run_id, node_def.id, attempt, key, inp.model_dump())
        log("intent", node=node_def.id, attempt=attempt, key=key)

        try:
            out = await node.run(inp, ctx)  # type: ignore[attr-defined]
        except Exception as e:
            await state.mark_error(run_id, node_def.id, attempt, f"{type(e).__name__}: {e}")
            log("error", node=node_def.id, attempt=attempt, error=f"{type(e).__name__}: {e}")
            span.record_exception(e)
            raise

        await state.write_outcome(run_id, node_def.id, attempt, out.model_dump())
        log("outcome", node=node_def.id, attempt=attempt)

        if scenario.for_node(node_def.id).fail_run_after:
            log("error", node=node_def.id,
                injected=f"run fails downstream of {node_def.id} (scenario knob)")
            raise InjectedRunFailure(
                f"injected: workflow failed after {node_def.id} outcome landed"
            )
        return out


def _parse_outcome(node_def: NodeDef, out: dict) -> BaseModel:
    from common.nodes import OUTPUT_MODELS

    if node_def.out and node_def.out in OUTPUT_MODELS:
        return OUTPUT_MODELS[node_def.out].model_validate(out)
    raise PermanentError(f"node {node_def.id} has no resolvable output model")


async def compensate_run(
    workflow: Workflow,
    nodes: dict[str, object],
    *,
    run_id: str,
    state: StateStore,
    reason: str,
) -> list[str]:
    """Walk completed effect nodes in reverse order and run their compensations.
    Each compensation is recorded as `<node_id>:compensate` so the trace shows it."""
    compensated: list[str] = []
    order = workflow.topo_order()
    done = {a.node_id: a for a in await state.attempts(run_id)
            if a.outcome is not None and not a.voided}
    for node_id in reversed(order):
        node_def = workflow.node(node_id)
        node = nodes.get(node_id)
        if node_def.kind != "effect" or node_id not in done or not hasattr(node, "compensate"):
            continue
        attempt_row = done[node_id]
        inp = _parse_input(node_def, attempt_row.inp)
        out = _parse_outcome(node_def, attempt_row.outcome or {})
        ctx = Context(run_id=run_id, node_id=node_id, attempt=attempt_row.attempt,
                      trace_id=f"{run_id}:{node_id}")
        comp_id = f"{node_id}:compensate"
        comp_attempt = await state.next_attempt(run_id, comp_id)
        await state.write_intent(
            run_id, comp_id, comp_attempt, f"{run_id}:{comp_id}:{comp_attempt}",
            attempt_row.outcome or {},
        )
        await node.compensate(inp, out, ctx)  # type: ignore[attr-defined]
        await state.write_outcome(run_id, comp_id, comp_attempt, {"reason": reason})
        log("compensate", node=node_id, target=node_def.compensate, reason=reason)
        compensated.append(node_id)
    return compensated


def _parse_input(node_def: NodeDef, inp: dict) -> BaseModel:
    from common.nodes import HandoffInput

    # Only effect nodes need their input re-hydrated (for compensate); handoff
    # is the only one in this workflow.
    return HandoffInput.model_validate(inp)
