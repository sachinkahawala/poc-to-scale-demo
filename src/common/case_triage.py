"""The six case-triage nodes, implementing the Node protocol from nodes.py.

These are deliberately framework-free: the post's claim is that nodes are a
small typed contract and the runtime is someone else's problem. The LangGraph
and MSAF variants wire these same objects into their own graphs.

The HandoffNode mirrors the post's effect-node example: forward and reverse
live on the same node, and the idempotency key is the request id the "CRM"
(the outbox table in the state store) can be queried by afterwards.
"""

from __future__ import annotations

import os

from pydantic import BaseModel

from common.llm_gateway import LLMGateway
from common.nodes import (
    CaseInput,
    ClassifyResult,
    Context,
    Decision,
    EnrichResult,
    HandoffInput,
    HandoffOutput,
    Ref,
    RefBundle,
    ReviewOutcome,
    TransientError,
    attempt_key,
    input_hash_key,
)
from common.scenarios import Scenario
from common.state import StateStore
from common.tracing import log


class CRM:
    """The post's `crm.create_case` / `crm.cancel_case`, backed by the outbox
    table: same shape as a real third-party handoff (queryable by request id),
    none of the plumbing."""

    def __init__(self, state: StateStore) -> None:
        self.state = state

    async def create_case(self, payload: dict, *, run_id: str, request_id: str):
        row, created = await self.state.outbox_put(
            request_id, run_id, "crm.create_case", payload
        )
        if not created:
            log("short-circuit", crm="create_case", request_id=request_id,
                case_id=row.external_id, note="already delivered")
        return row

    async def get_case(self, request_id: str):
        return await self.state.outbox_find(request_id)

    async def cancel_case(self, case_id: str, *, reason: str) -> bool:
        return await self.state.outbox_cancel(case_id, reason)


def _inject_transient(scenario: Scenario, node_id: str, attempt: int) -> None:
    faults = scenario.for_node(node_id)
    if attempt <= faults.fail_transient:
        log("error", node=node_id, attempt=attempt,
            injected=f"TransientError ({attempt}/{faults.fail_transient})")
        raise TransientError(f"injected transient failure on {node_id} attempt {attempt}")


class ClassifyNode:
    kind = "det"

    def __init__(self, scenario: Scenario) -> None:
        self.scenario = scenario

    def idempotency_key(self, inp: BaseModel, ctx: Context) -> str:
        return input_hash_key(inp, ctx)

    async def run(self, inp: CaseInput, ctx: Context) -> ClassifyResult:  # type: ignore[override]
        _inject_transient(self.scenario, ctx.node_id, ctx.attempt)
        text = f"{inp.subject} {inp.body}".lower()
        incident_words = ("down", "outage", "error", "fail", "crash", "broken", "500")
        category = "incident" if any(w in text for w in incident_words) else (
            "request" if "please" in text or "can you" in text else "question"
        )
        severity = "high" if any(w in text for w in ("outage", "production", "all users")) else (
            "medium" if category == "incident" else "low"
        )
        tags = sorted({w for w in ("billing", "auth", "api", "checkout", "login") if w in text})
        return ClassifyResult.model_validate(
            {"category": category, "severity": severity, "tags": tags}
        )


class EnrichInput(BaseModel):
    case: CaseInput
    classification: ClassifyResult


class EnrichNode:
    kind = "llm"

    SYSTEM = (
        "You are an incident triage assistant. Given a support case and its "
        "classification, produce a concise enrichment: a two-sentence summary, "
        "an impact statement, and the list of likely affected systems. "
        "Be specific and conservative; do not invent facts."
    )

    def __init__(self, gateway: LLMGateway, model: str, scenario: Scenario) -> None:
        self.gateway = gateway
        self.model = model
        self.scenario = scenario

    def idempotency_key(self, inp: BaseModel, ctx: Context) -> str:
        return input_hash_key(inp, ctx)

    async def run(self, inp: EnrichInput, ctx: Context) -> EnrichResult:  # type: ignore[override]
        _inject_transient(self.scenario, ctx.node_id, ctx.attempt)
        out, usage = await self.gateway.complete(
            self.model,
            run_id=ctx.run_id,
            system=self.SYSTEM,
            user=(
                f"Case {inp.case.case_id} from {inp.case.reporter}\n"
                f"Subject: {inp.case.subject}\nBody: {inp.case.body}\n"
                f"Classified: {inp.classification.model_dump_json()}"
            ),
            output_model=EnrichResult,
        )
        log("llm", node=ctx.node_id, model=self.model, stub=usage.stub,
            tokens=f"{usage.prompt_tokens}+{usage.completion_tokens}",
            cached=usage.cached_tokens, cost=f"${usage.cost_usd:.5f}")
        return out  # type: ignore[return-value]


class FetchRefsNode:
    kind = "det"

    def __init__(self, scenario: Scenario) -> None:
        self.scenario = scenario

    def idempotency_key(self, inp: BaseModel, ctx: Context) -> str:
        return input_hash_key(inp, ctx)

    async def run(self, inp: CaseInput, ctx: Context) -> RefBundle:  # type: ignore[override]
        _inject_transient(self.scenario, ctx.node_id, ctx.attempt)
        seed = sum(ord(c) for c in inp.case_id)
        return RefBundle(
            refs=[
                Ref(ref_id=f"KB-{seed % 900 + 100}", title="Similar past case",
                    similarity=0.91),
                Ref(ref_id=f"KB-{seed % 700 + 200}", title="Runbook entry",
                    similarity=0.78),
            ]
        )


class DecideInput(BaseModel):
    case: CaseInput
    classification: ClassifyResult
    enrichment: EnrichResult | None = None
    refs: RefBundle


class DecideNode:
    kind = "llm"

    SYSTEM = (
        "You are a triage decision maker. Given a case, its classification, "
        "optional enrichment, and reference material, decide the action "
        "(escalate, resolve, or reassign), with a confidence in [0, 1] and a "
        "one-sentence rationale."
    )

    def __init__(self, gateway: LLMGateway, model: str, scenario: Scenario) -> None:
        self.gateway = gateway
        self.model = model
        self.scenario = scenario

    def idempotency_key(self, inp: BaseModel, ctx: Context) -> str:
        return input_hash_key(inp, ctx)

    async def run(self, inp: DecideInput, ctx: Context) -> Decision:  # type: ignore[override]
        _inject_transient(self.scenario, ctx.node_id, ctx.attempt)
        out, usage = await self.gateway.complete(
            self.model,
            run_id=ctx.run_id,
            system=self.SYSTEM,
            user=inp.model_dump_json(),
            output_model=Decision,
        )
        decision: Decision = out  # type: ignore[assignment]
        log("llm", node=ctx.node_id, model=self.model, stub=usage.stub,
            tokens=f"{usage.prompt_tokens}+{usage.completion_tokens}",
            cached=usage.cached_tokens, cost=f"${usage.cost_usd:.5f}")
        forced = self.scenario.for_node(ctx.node_id).force_confidence
        if forced is not None:
            log("outcome", node=ctx.node_id, injected=f"confidence forced to {forced}")
            decision = decision.model_copy(update={"confidence": forced})
        return decision


class ReviewNode:
    """Human nodes don't run - the runtime parks the run and an event wakes it.
    The object exists so the registry is total and the kind is inspectable."""

    kind = "human"

    def idempotency_key(self, inp: BaseModel, ctx: Context) -> str:
        return attempt_key(ctx)

    async def run(self, inp: BaseModel, ctx: Context) -> ReviewOutcome:  # type: ignore[override]
        raise NotImplementedError("human nodes are parked by the runtime, not executed")


class HandoffNode:
    kind = "effect"

    def __init__(self, crm: CRM, scenario: Scenario) -> None:
        self.crm = crm
        self.scenario = scenario

    def idempotency_key(self, inp: HandoffInput, ctx: Context) -> str:
        return f"handoff:{ctx.run_id}:{ctx.node_id}:{ctx.attempt}"

    async def run(self, inp: HandoffInput, ctx: Context) -> HandoffOutput:  # type: ignore[override]
        _inject_transient(self.scenario, ctx.node_id, ctx.attempt)
        case = await self.crm.create_case(
            inp.model_dump(), run_id=ctx.run_id,
            request_id=self.idempotency_key(inp, ctx),
        )
        if self.scenario.for_node(ctx.node_id).crash_after_effect and ctx.attempt == 1:
            # The load-bearing moment: the effect has landed, the outcome has not
            # been written. A real crash, not an exception - nothing gets to clean up.
            log("crash", node=ctx.node_id, attempt=ctx.attempt,
                note="process dies before write_outcome (injected)")
            os._exit(1)
        return HandoffOutput(case_id=case.external_id)

    async def recover(
        self, prior_key: str, inp: HandoffInput, ctx: Context
    ) -> HandoffOutput | None:
        """The 'query outcome by request_id' arm of the post's sequence diagram."""
        case = await self.crm.get_case(prior_key)
        if case is None:
            return None
        return HandoffOutput(case_id=case.external_id)

    async def compensate(self, inp: HandoffInput, out: HandoffOutput, ctx: Context) -> None:
        await self.crm.cancel_case(out.case_id, reason="workflow rolled back")


def build_nodes(gateway: LLMGateway, state: StateStore, scenario: Scenario,
                models: dict[str, str]) -> dict[str, object]:
    """Registry of node id -> Node, shared by every variant of every framework.
    `models` maps node id -> model name, read from workflow.yaml by the caller."""
    crm = CRM(state)
    return {
        "classify": ClassifyNode(scenario),
        "enrich": EnrichNode(gateway, models["enrich"], scenario),
        "fetch_refs": FetchRefsNode(scenario),
        "decide": DecideNode(gateway, models["decide"], scenario),
        "review": ReviewNode(),
        "handoff": HandoffNode(crm, scenario),
    }


def build_input(node_id: str, case: CaseInput, outputs: dict[str, BaseModel]) -> BaseModel:
    """Compose each node's typed input from the trigger and upstream outputs.
    Both frameworks call this, so 'identical ground' stays identical."""
    if node_id in ("classify", "fetch_refs"):
        return case
    if node_id == "enrich":
        return EnrichInput(case=case, classification=outputs["classify"])  # type: ignore[arg-type]
    if node_id == "decide":
        return DecideInput(
            case=case,
            classification=outputs["classify"],  # type: ignore[arg-type]
            enrichment=outputs.get("enrich"),  # type: ignore[arg-type]
            refs=outputs["fetch_refs"],  # type: ignore[arg-type]
        )
    if node_id == "review":
        return outputs["decide"]
    if node_id == "handoff":
        decision: Decision = outputs["decide"]  # type: ignore[assignment]
        refs: RefBundle = outputs["fetch_refs"]  # type: ignore[assignment]
        enrichment = outputs.get("enrich")
        return HandoffInput(
            case_id=case.case_id,
            action=decision.action,
            summary=enrichment.summary if isinstance(enrichment, EnrichResult) else case.subject,
            refs=[r.ref_id for r in refs.refs],
        )
    raise KeyError(node_id)
