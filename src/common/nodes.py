"""The node contract from the post, plus the typed I/O models for case-triage.

The `Context` and `Node` definitions are lifted verbatim from
https://coldforge.me/blog/from-poc-to-scale-long-running-ai-workflows -
they are the one contract both framework variants implement.
"""

from __future__ import annotations

import hashlib
from typing import Literal, Protocol, runtime_checkable

from pydantic import BaseModel, Field


class Context(BaseModel):
    run_id: str
    node_id: str
    attempt: int
    trace_id: str


@runtime_checkable
class Node(Protocol):
    """Every workflow node implements this.
    `compensate` is optional and only meaningful for effect nodes."""

    kind: str  # "det" | "llm" | "human" | "effect"

    def idempotency_key(self, inp: BaseModel, ctx: Context) -> str: ...
    async def run(self, inp: BaseModel, ctx: Context) -> BaseModel: ...


class TransientError(Exception):
    """Worth retrying: rate limits, timeouts, flaky upstreams."""


class PermanentError(Exception):
    """Not worth retrying: bad input, failed validation, budget exhausted."""


def input_hash_key(inp: BaseModel, ctx: Context) -> str:
    """Default idempotency key for det/llm nodes: a hash of the input.

    Same input, same node -> same key, so a re-run is recognisable as a re-run.
    """
    digest = hashlib.sha256(inp.model_dump_json().encode()).hexdigest()[:16]
    return f"{ctx.run_id}:{ctx.node_id}:{digest}"


def attempt_key(ctx: Context) -> str:
    """Idempotency key for effect nodes: the bridge to the outside world.

    Includes the attempt so the state store can tell attempts apart; recovery
    after a crash queries the *previous* attempt's key (see executor.py).
    """
    return f"{ctx.run_id}:{ctx.node_id}:{ctx.attempt}"


# --- Typed I/O for the case-triage workflow ------------------------------------
# workflow.yaml names these models in each node's `out` field; the loader
# resolves them via OUTPUT_MODELS below.


class CaseInput(BaseModel):
    """The trigger payload that starts a run."""

    case_id: str
    subject: str
    body: str
    reporter: str


class ClassifyResult(BaseModel):
    category: Literal["incident", "request", "question"]
    severity: Literal["low", "medium", "high"]
    tags: list[str] = Field(default_factory=list)


class EnrichResult(BaseModel):
    summary: str
    impact: str
    affected_systems: list[str] = Field(default_factory=list)


class Ref(BaseModel):
    ref_id: str
    title: str
    similarity: float


class RefBundle(BaseModel):
    refs: list[Ref] = Field(default_factory=list)


class Decision(BaseModel):
    action: Literal["escalate", "resolve", "reassign"]
    confidence: float
    rationale: str


class ReviewOutcome(BaseModel):
    approved: bool
    reviewer: str = ""
    note: str = ""


class HandoffInput(BaseModel):
    case_id: str
    action: str
    summary: str
    refs: list[str] = Field(default_factory=list)


class HandoffOutput(BaseModel):
    case_id: str
    recovered_from_attempt: int | None = None


OUTPUT_MODELS: dict[str, type[BaseModel]] = {
    "ClassifyResult": ClassifyResult,
    "EnrichResult": EnrichResult,
    "RefBundle": RefBundle,
    "Decision": Decision,
    "ReviewOutcome": ReviewOutcome,
    "HandoffOutput": HandoffOutput,
}
