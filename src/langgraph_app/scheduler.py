"""Scheduler deployable for the LangGraph variant.

The scheduler never executes nodes, so it is framework-agnostic; the shared
implementation lives in common/scheduling.py. This module exists so the
variant is a complete scheduler+worker pair, and pins its defaults.
"""

from __future__ import annotations

from common.scheduling import build_app, submit_run, wake  # noqa: F401
from common.scheduling import serve as _serve


async def serve(host: str = "0.0.0.0", port: int = 8400,
                framework: str = "langgraph") -> None:
    await _serve(host=host, port=port, framework=framework)
