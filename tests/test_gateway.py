"""Gateway behaviours that must hold regardless of provider: deterministic
stub output, the per-run budget cap, and the token-bucket rate limit."""

import time

import pytest

from common.llm_gateway import BudgetExceededError, LLMGateway
from common.nodes import Decision, EnrichResult


@pytest.fixture
def gateway():
    return LLMGateway(client=None, rate_rps=1000, run_budget_usd=0.5)


async def test_stub_output_is_deterministic_and_valid(gateway):
    a, usage = await gateway.complete(
        "gpt-4o", run_id="r1", system="s", user="u", output_model=EnrichResult
    )
    b, _ = await gateway.complete(
        "gpt-4o", run_id="r1", system="s", user="u", output_model=EnrichResult
    )
    assert isinstance(a, EnrichResult)
    assert a == b
    assert usage.stub and usage.cost_usd == 0.0


async def test_stub_handles_literals_and_floats(gateway):
    decision, _ = await gateway.complete(
        "gpt-4o-mini", run_id="r1", system="s", user="u", output_model=Decision
    )
    assert decision.action in ("escalate", "resolve", "reassign")
    assert decision.confidence == 0.9


async def test_budget_cap_is_per_run(gateway):
    gateway._spend["r1"] = 0.6  # over the 0.5 budget
    with pytest.raises(BudgetExceededError):
        await gateway.complete(
            "gpt-4o", run_id="r1", system="s", user="u", output_model=EnrichResult
        )
    # other runs unaffected
    await gateway.complete(
        "gpt-4o", run_id="r2", system="s", user="u", output_model=EnrichResult
    )


async def test_rate_limit_spaces_out_calls():
    gateway = LLMGateway(client=None, rate_rps=10, run_budget_usd=1)
    start = time.monotonic()
    for _ in range(15):
        await gateway.complete(
            "gpt-4o", run_id="r1", system="s", user="u", output_model=EnrichResult
        )
    # 15 calls at 10 rps with burst 10 needs ~0.5s of waiting
    assert time.monotonic() - start >= 0.4


def test_deployment_mapping_from_env(monkeypatch):
    monkeypatch.setenv("MODEL_DEPLOYMENT_GPT_4O", "my-gpt4o-deployment")
    monkeypatch.delenv("AZURE_OPENAI_ENDPOINT", raising=False)
    gateway = LLMGateway.from_env()
    assert gateway.stub
    assert gateway.deployment_for("gpt-4o") == "my-gpt4o-deployment"
    assert gateway.deployment_for("unmapped") == "unmapped"
