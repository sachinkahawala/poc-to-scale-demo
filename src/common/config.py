"""Backend selection. POC variants get in-memory everything (that's the POC's
defining property); prod variants pick durable backends from the environment."""

from __future__ import annotations

import os
from pathlib import Path

from dotenv import load_dotenv

from common.queue import Broker, InProcessBroker, LocalBroker, ServiceBusBroker
from common.state import InMemoryStateStore, PostgresStateStore, SqliteStateStore, StateStore

load_dotenv()


def data_dir() -> Path:
    d = Path(os.environ.get("DEMO_DATA_DIR", ".demo"))
    d.mkdir(parents=True, exist_ok=True)
    return d


def make_state_store(variant: str) -> StateStore:
    if variant == "poc":
        return InMemoryStateStore()
    backend = os.environ.get("DEMO_STATE_BACKEND", "sqlite")
    if backend == "memory":
        return InMemoryStateStore()
    if backend == "sqlite":
        return SqliteStateStore(str(data_dir() / "state.db"))
    if backend == "postgres":
        return PostgresStateStore(
            os.environ.get("POSTGRES_DSN", "postgresql://demo:demo@localhost:5432/demo")
        )
    raise ValueError(f"unknown DEMO_STATE_BACKEND {backend!r}")


def make_broker(variant: str) -> Broker:
    if variant == "poc":
        return InProcessBroker()
    backend = os.environ.get("DEMO_BROKER_BACKEND", "local")
    if backend == "inprocess":
        return InProcessBroker()
    if backend == "local":
        return LocalBroker(str(data_dir() / "queue.db"))
    if backend == "servicebus":
        return ServiceBusBroker(
            os.environ["SERVICEBUS_CONNECTION_STRING"],
            os.environ.get("SERVICEBUS_QUEUE", "tasks"),
        )
    raise ValueError(f"unknown DEMO_BROKER_BACKEND {backend!r}")


def scheduler_url() -> str:
    return os.environ.get("SCHEDULER_URL", "http://localhost:8400")
