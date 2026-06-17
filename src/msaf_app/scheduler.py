"""Scheduler deployable for the Microsoft Agent Framework variant.

Identical to the LangGraph one on purpose: the scheduler only knows
"advance run r". What advancing means is the worker's business - that's
where the frameworks actually differ. Shared code: common/scheduling.py.
"""

from __future__ import annotations

from common.scheduling import build_app, submit_run, wake  # noqa: F401
from common.scheduling import serve as _serve


async def serve(host: str = "0.0.0.0", port: int = 8400,
                framework: str = "msaf") -> None:
    await _serve(host=host, port=port, framework=framework)
