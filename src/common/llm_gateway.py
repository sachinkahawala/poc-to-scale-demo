"""The one place that talks to the model provider.

All `llm` nodes call through here, which is exactly the post's argument: when
the provider rate-limits, degrades, or the bill needs explaining, one module
knows. Owns:

  - logical model name -> Azure OpenAI deployment mapping (env: MODEL_DEPLOYMENT_*)
  - a token-bucket rate limit per deployment
  - a per-run budget cap
  - prompt-cache-friendly request shape (stable system prefix first; Azure OpenAI
    caches prompt prefixes automatically on supported models - cached token counts
    are surfaced in the usage we return)
  - a deterministic stub mode when no endpoint is configured, so every scenario
    runs offline with zero spend
"""

from __future__ import annotations

import asyncio
import hashlib
import os
import time
import types
import typing
from dataclasses import dataclass
from typing import Any, Literal

from pydantic import BaseModel

from common.nodes import PermanentError, TransientError

# USD per 1M tokens (prompt, completion). Rough public list prices; the point is
# the budget mechanism, not the accounting precision.
PRICES: dict[str, tuple[float, float]] = {
    "gpt-4o": (2.50, 10.00),
    "gpt-4o-mini": (0.15, 0.60),
}
DEFAULT_PRICE = (5.00, 15.00)  # unknown models get a pessimistic price


class BudgetExceededError(PermanentError):
    pass


@dataclass
class Usage:
    model: str
    prompt_tokens: int
    completion_tokens: int
    cached_tokens: int
    cost_usd: float
    stub: bool = False


class _TokenBucket:
    def __init__(self, rps: float) -> None:
        self.rps = rps
        self.capacity = max(1.0, rps)
        self.tokens = self.capacity
        self.updated = time.monotonic()

    async def acquire(self) -> float:
        """Take one token, sleeping if the bucket is empty. Returns the wait."""
        waited = 0.0
        while True:
            now = time.monotonic()
            self.tokens = min(self.capacity, self.tokens + (now - self.updated) * self.rps)
            self.updated = now
            if self.tokens >= 1:
                self.tokens -= 1
                return waited
            deficit = (1 - self.tokens) / self.rps
            waited += deficit
            await asyncio.sleep(deficit)


class LLMGateway:
    def __init__(
        self,
        *,
        client: Any = None,  # openai.AsyncAzureOpenAI | None (None -> stub mode)
        deployments: dict[str, str] | None = None,
        rate_rps: float = 2.0,
        run_budget_usd: float = 0.50,
    ) -> None:
        self.client = client
        self.deployments = deployments or {}
        self.rate_rps = rate_rps
        self.run_budget_usd = run_budget_usd
        self._buckets: dict[str, _TokenBucket] = {}
        self._spend: dict[str, float] = {}  # run_id -> usd

    @classmethod
    def from_env(cls) -> LLMGateway:
        endpoint = os.environ.get("AZURE_OPENAI_ENDPOINT", "").strip()
        client = None
        if endpoint:
            from openai import AsyncAzureOpenAI

            client = AsyncAzureOpenAI(
                azure_endpoint=endpoint,
                api_key=os.environ["AZURE_OPENAI_API_KEY"],
                api_version=os.environ.get("AZURE_OPENAI_API_VERSION", "2024-10-21"),
            )
        deployments = {
            key.removeprefix("MODEL_DEPLOYMENT_").lower().replace("_", "-"): value
            for key, value in os.environ.items()
            if key.startswith("MODEL_DEPLOYMENT_") and value
        }
        return cls(
            client=client,
            deployments=deployments,
            rate_rps=float(os.environ.get("LLM_RATE_LIMIT_RPS", "2")),
            run_budget_usd=float(os.environ.get("LLM_RUN_BUDGET_USD", "0.50")),
        )

    @property
    def stub(self) -> bool:
        return self.client is None

    def spend(self, run_id: str) -> float:
        return self._spend.get(run_id, 0.0)

    def deployment_for(self, model: str) -> str:
        return self.deployments.get(model, model)

    async def complete(
        self,
        model: str,
        *,
        run_id: str,
        system: str,
        user: str,
        output_model: type[BaseModel],
    ) -> tuple[BaseModel, Usage]:
        if self._spend.get(run_id, 0.0) >= self.run_budget_usd:
            raise BudgetExceededError(
                f"run {run_id} exceeded its model budget "
                f"(${self._spend[run_id]:.4f} >= ${self.run_budget_usd:.2f})"
            )

        deployment = self.deployment_for(model)
        bucket = self._buckets.setdefault(deployment, _TokenBucket(self.rate_rps))
        await bucket.acquire()

        if self.client is None:
            out = _stub_output(output_model, seed=f"{system}|{user}")
            usage = Usage(model, prompt_tokens=0, completion_tokens=0,
                          cached_tokens=0, cost_usd=0.0, stub=True)
            self._spend.setdefault(run_id, 0.0)
            return out, usage

        import openai

        try:
            response = await self.client.beta.chat.completions.parse(
                model=deployment,
                messages=[
                    # Stable system prefix first: Azure OpenAI prompt caching keys
                    # on the prefix, so the static part must not move per request.
                    {"role": "system", "content": system},
                    {"role": "user", "content": user},
                ],
                response_format=output_model,
            )
        except (openai.RateLimitError, openai.APITimeoutError,
                openai.APIConnectionError, openai.InternalServerError) as e:
            raise TransientError(f"model call failed transiently: {e}") from e

        parsed = response.choices[0].message.parsed
        if parsed is None:
            raise TransientError("model returned no parsable output")
        u = response.usage
        cached = 0
        if u and u.prompt_tokens_details:
            cached = u.prompt_tokens_details.cached_tokens or 0
        in_price, out_price = PRICES.get(model, DEFAULT_PRICE)
        cost = 0.0
        if u:
            cost = (u.prompt_tokens * in_price + u.completion_tokens * out_price) / 1_000_000
        self._spend[run_id] = self._spend.get(run_id, 0.0) + cost
        usage = Usage(
            model,
            prompt_tokens=u.prompt_tokens if u else 0,
            completion_tokens=u.completion_tokens if u else 0,
            cached_tokens=cached,
            cost_usd=cost,
        )
        return parsed, usage


def _stub_output(output_model: type[BaseModel], seed: str) -> BaseModel:
    """Deterministic, schema-valid output: same input, same answer, no network."""
    digest = hashlib.sha256(seed.encode()).hexdigest()
    values: dict[str, Any] = {}
    for name, field in output_model.model_fields.items():
        values[name] = _stub_value(name, field.annotation, digest)
    return output_model.model_validate(values)


def _stub_value(name: str, annotation: Any, digest: str) -> Any:
    origin = typing.get_origin(annotation)
    if origin is Literal:
        options = typing.get_args(annotation)
        return options[int(digest[:8], 16) % len(options)]
    if origin in (list, set, tuple):
        return []
    if origin in (typing.Union, types.UnionType):
        non_none = [a for a in typing.get_args(annotation) if a is not type(None)]
        return _stub_value(name, non_none[0], digest) if non_none else None
    if annotation is float:
        return 0.9
    if annotation is int:
        return 1
    if annotation is bool:
        return True
    if annotation is str:
        return f"[stub:{digest[:8]}] deterministic {name}"
    return None
