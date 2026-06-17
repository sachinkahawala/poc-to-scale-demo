"""Fault-injection knobs, loaded from scenarios/*.yaml.

A scenario is a named input plus a set of per-node faults. Nodes and the
executor honour these knobs; nothing else in the runtime knows scenarios
exist, which is the point - the runtime patterns are what survive the faults.
"""

from __future__ import annotations

import os
from pathlib import Path

import yaml
from pydantic import BaseModel, Field

from common.nodes import CaseInput

SCENARIO_ENV = "DEMO_SCENARIO"


class NodeFaults(BaseModel):
    # Raise TransientError on attempts 1..N (the retry policy then earns its keep).
    fail_transient: int = 0
    # os._exit(1) after the side effect lands but before the outcome is written,
    # on attempt 1 only. The load-bearing knob.
    crash_after_effect: bool = False
    # Pin the decide node's confidence (e.g. 0.6 to force human review).
    force_confidence: float | None = None
    # After this node's outcome is recorded, fail the run with PermanentError -
    # simulates a downstream failure/cancellation so compensations fire.
    fail_run_after: bool = False


class Scenario(BaseModel):
    name: str
    description: str = ""
    variant: str = "prod"  # which variant this scenario demonstrates by default
    input: CaseInput
    faults: dict[str, NodeFaults] = Field(default_factory=dict)

    def for_node(self, node_id: str) -> NodeFaults:
        return self.faults.get(node_id, NodeFaults())


def scenarios_dir() -> Path:
    return Path(os.environ.get("DEMO_SCENARIOS_DIR", "scenarios"))


def load_scenario(name: str) -> Scenario:
    path = scenarios_dir() / f"{name.replace('_', '-')}.yaml"
    if not path.exists():
        available = ", ".join(sorted(p.stem for p in scenarios_dir().glob("*.yaml")))
        raise FileNotFoundError(f"no scenario {name!r}; available: {available}")
    with open(path) as f:
        return Scenario.model_validate(yaml.safe_load(f))


def empty_scenario(name: str = "adhoc", case: CaseInput | None = None) -> Scenario:
    return Scenario(
        name=name,
        input=case
        or CaseInput(case_id="CASE-0", subject="ad hoc", body="ad hoc run", reporter="cli"),
    )
