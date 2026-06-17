"""At-least-once task brokers.

A task says "advance run r" - coarse on purpose. The framework runtime owns
graph traversal inside the worker; the queue's job is redelivery when a worker
dies and backpressure when there are more runs than workers. See
docs/ARCHITECTURE.md for why this granularity (vs one task per node) is a dial,
not a doctrine.

  InProcessBroker  - asyncio queue; the POC variant. Dies with the process.
  LocalBroker      - durable sqlite-backed queue with visibility locks; the
                     zero-dependency local default. A crashed worker's task
                     becomes visible again when its lock expires.
  ServiceBusBroker - Azure Service Bus (emulator locally, real thing on Azure).
"""

from __future__ import annotations

import asyncio
import json
import os
import time
from dataclasses import dataclass, field
from typing import Any


class BrokerDependencyError(RuntimeError):
    pass


def _servicebus_extra_error() -> BrokerDependencyError:
    return BrokerDependencyError(
        "ServiceBusBroker requires the optional Azure dependencies. "
        "Install them with: uv sync --extra langgraph --extra msaf --extra azure"
    )


@dataclass
class Task:
    run_id: str
    action: str = "advance"  # advance | compensate
    data: dict[str, Any] = field(default_factory=dict)
    delivery_count: int = 1
    _receipt: Any = None  # broker-specific handle (row id, SB message)

    def body(self) -> str:
        return json.dumps({"run_id": self.run_id, "action": self.action, "data": self.data})

    @classmethod
    def from_body(cls, body: str, delivery_count: int, receipt: Any) -> Task:
        d = json.loads(body)
        return cls(d["run_id"], d["action"], d.get("data", {}), delivery_count, receipt)


class Broker:
    async def setup(self) -> None: ...
    async def close(self) -> None: ...

    async def enqueue(self, task: Task, delay: float = 0) -> None:
        raise NotImplementedError

    async def pop(self, timeout: float = 5.0) -> Task | None:
        raise NotImplementedError

    async def retry(self, task: Task, delay: float) -> None:
        raise NotImplementedError

    async def ack(self, task: Task) -> None:
        raise NotImplementedError

    async def dead_letter(self, task: Task, reason: str) -> None:
        raise NotImplementedError


class InProcessBroker(Broker):
    def __init__(self) -> None:
        self._queue: asyncio.Queue[Task] = asyncio.Queue()
        self.dead: list[tuple[Task, str]] = []

    async def enqueue(self, task: Task, delay: float = 0) -> None:
        if delay > 0:
            loop = asyncio.get_running_loop()
            loop.call_later(delay, self._queue.put_nowait, task)
        else:
            self._queue.put_nowait(task)

    async def pop(self, timeout: float = 5.0) -> Task | None:
        try:
            return await asyncio.wait_for(self._queue.get(), timeout)
        except TimeoutError:
            return None

    async def retry(self, task: Task, delay: float) -> None:
        task.delivery_count += 1
        await self.enqueue(task, delay)

    async def ack(self, task: Task) -> None:
        pass

    async def dead_letter(self, task: Task, reason: str) -> None:
        self.dead.append((task, reason))


class LocalBroker(Broker):
    """Durable queue in a sqlite file, claimable across processes.

    pop() claims a task by setting a visibility lock in one atomic UPDATE.
    A worker that dies holding a task never acks; the lock expires and the
    next pop() sees the task again - the same at-least-once contract Service
    Bus gives you, small enough to read in one sitting.
    """

    def __init__(self, path: str, lock_seconds: float | None = None) -> None:
        self.path = path
        self.lock_seconds = lock_seconds or float(os.environ.get("DEMO_LOCK_SECONDS", "15"))
        self._db: Any = None

    async def setup(self) -> None:
        import aiosqlite

        self._db = await aiosqlite.connect(self.path)
        await self._db.execute("PRAGMA journal_mode=WAL")
        await self._db.execute("PRAGMA busy_timeout=10000")
        await self._db.execute(
            """CREATE TABLE IF NOT EXISTS tasks (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                body TEXT NOT NULL,
                visible_at REAL NOT NULL,
                locked_until REAL,
                delivery_count INTEGER NOT NULL DEFAULT 0,
                dead INTEGER NOT NULL DEFAULT 0,
                dead_reason TEXT
            )"""
        )
        await self._db.commit()

    async def close(self) -> None:
        if self._db:
            await self._db.close()

    async def enqueue(self, task: Task, delay: float = 0) -> None:
        await self._db.execute(
            "INSERT INTO tasks (body, visible_at) VALUES (?, ?)",
            (task.body(), time.time() + delay),
        )
        await self._db.commit()

    async def _claim(self) -> Task | None:
        now = time.time()
        cursor = await self._db.execute(
            """UPDATE tasks
               SET locked_until = ?, delivery_count = delivery_count + 1
               WHERE id = (
                   SELECT id FROM tasks
                   WHERE dead = 0 AND visible_at <= ?
                     AND (locked_until IS NULL OR locked_until <= ?)
                   ORDER BY id LIMIT 1
               )
               RETURNING id, body, delivery_count""",
            (now + self.lock_seconds, now, now),
        )
        row = await cursor.fetchone()
        await self._db.commit()
        if row is None:
            return None
        return Task.from_body(row[1], delivery_count=row[2], receipt=row[0])

    async def pop(self, timeout: float = 5.0) -> Task | None:
        deadline = time.time() + timeout
        while True:
            task = await self._claim()
            if task is not None:
                return task
            if time.time() >= deadline:
                return None
            await asyncio.sleep(0.2)

    async def retry(self, task: Task, delay: float) -> None:
        await self._db.execute(
            "UPDATE tasks SET visible_at = ?, locked_until = NULL WHERE id = ?",
            (time.time() + delay, task._receipt),
        )
        await self._db.commit()

    async def ack(self, task: Task) -> None:
        await self._db.execute("DELETE FROM tasks WHERE id = ?", (task._receipt,))
        await self._db.commit()

    async def dead_letter(self, task: Task, reason: str) -> None:
        await self._db.execute(
            "UPDATE tasks SET dead = 1, dead_reason = ? WHERE id = ?",
            (reason, task._receipt),
        )
        await self._db.commit()

    async def pending(self) -> int:
        cursor = await self._db.execute("SELECT COUNT(*) FROM tasks WHERE dead = 0")
        return (await cursor.fetchone())[0]


class ServiceBusBroker(Broker):
    def __init__(self, connection_string: str, queue_name: str) -> None:
        self.connection_string = connection_string
        self.queue_name = queue_name
        self._client: Any = None
        self._receiver: Any = None
        self._sender: Any = None

    async def setup(self) -> None:
        try:
            from azure.servicebus.aio import ServiceBusClient
        except ModuleNotFoundError as exc:
            if exc.name and exc.name.startswith("azure"):
                raise _servicebus_extra_error() from exc
            raise

        self._client = ServiceBusClient.from_connection_string(self.connection_string)
        self._sender = self._client.get_queue_sender(self.queue_name)
        self._receiver = self._client.get_queue_receiver(self.queue_name)

    async def close(self) -> None:
        for c in (self._sender, self._receiver, self._client):
            if c is not None:
                await c.close()

    async def enqueue(self, task: Task, delay: float = 0) -> None:
        from datetime import UTC, datetime, timedelta

        try:
            from azure.servicebus import ServiceBusMessage
        except ModuleNotFoundError as exc:
            if exc.name and exc.name.startswith("azure"):
                raise _servicebus_extra_error() from exc
            raise

        msg = ServiceBusMessage(task.body())
        if delay > 0:
            await self._sender.schedule_messages(
                msg, datetime.now(UTC) + timedelta(seconds=delay)
            )
        else:
            await self._sender.send_messages(msg)

    async def pop(self, timeout: float = 5.0) -> Task | None:
        msgs = await self._receiver.receive_messages(
            max_message_count=1, max_wait_time=max(1, int(timeout))
        )
        if not msgs:
            return None
        msg = msgs[0]
        return Task.from_body(str(msg), delivery_count=msg.delivery_count, receipt=msg)

    async def retry(self, task: Task, delay: float) -> None:
        # Service Bus has no native delayed retry: schedule a copy, complete the original.
        await self.enqueue(
            Task(task.run_id, task.action, task.data, task.delivery_count + 1), delay
        )
        await self._receiver.complete_message(task._receipt)

    async def ack(self, task: Task) -> None:
        await self._receiver.complete_message(task._receipt)

    async def dead_letter(self, task: Task, reason: str) -> None:
        await self._receiver.dead_letter_message(task._receipt, reason=reason)
