"""Durable LangGraph checkpointers, matched to the configured state backend.

The checkpointer is what makes a crashed worker resumable: the graph's
position is persisted between supersteps, so a redelivered task re-enters the
graph where it left off instead of at the start.
"""

from __future__ import annotations

import os
from contextlib import asynccontextmanager

from common.config import data_dir


@asynccontextmanager
async def make_checkpointer():
    backend = os.environ.get("DEMO_STATE_BACKEND", "sqlite")
    if backend == "postgres":
        from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver

        dsn = os.environ.get("POSTGRES_DSN", "postgresql://demo:demo@localhost:5432/demo")
        async with AsyncPostgresSaver.from_conn_string(dsn) as saver:
            await saver.setup()
            yield saver
    elif backend == "sqlite":
        from langgraph.checkpoint.sqlite.aio import AsyncSqliteSaver

        async with AsyncSqliteSaver.from_conn_string(str(data_dir() / "checkpoints.db")) as saver:
            yield saver
    else:
        from langgraph.checkpoint.memory import MemorySaver

        yield MemorySaver()
