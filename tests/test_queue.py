"""LocalBroker semantics: claims, visibility locks, redelivery, DLQ.
These are the at-least-once guarantees the crash-mid-effect scenario rides on."""

import asyncio

import pytest

from common.queue import InProcessBroker, LocalBroker, Task


@pytest.fixture
async def broker(tmp_path):
    b = LocalBroker(str(tmp_path / "queue.db"), lock_seconds=0.4)
    await b.setup()
    yield b
    await b.close()


async def test_enqueue_pop_ack(broker):
    await broker.enqueue(Task(run_id="r1"))
    task = await broker.pop(timeout=1)
    assert task.run_id == "r1" and task.delivery_count == 1
    await broker.ack(task)
    assert await broker.pop(timeout=0.3) is None
    assert await broker.pending() == 0


async def test_unacked_task_is_redelivered_after_lock_expiry(broker):
    await broker.enqueue(Task(run_id="r1"))
    first = await broker.pop(timeout=1)
    assert first is not None
    # no ack - simulates the worker dying. Locked, so not immediately visible:
    assert await broker.pop(timeout=0.1) is None
    # ...but visible again once the lock expires, with a bumped delivery count.
    redelivered = await broker.pop(timeout=2)
    assert redelivered is not None and redelivered.delivery_count == 2


async def test_retry_delays_visibility(broker):
    await broker.enqueue(Task(run_id="r1"))
    task = await broker.pop(timeout=1)
    await broker.retry(task, delay=0.5)
    assert await broker.pop(timeout=0.2) is None
    later = await broker.pop(timeout=2)
    assert later is not None and later.run_id == "r1"


async def test_delayed_enqueue(broker):
    await broker.enqueue(Task(run_id="r1"), delay=0.4)
    assert await broker.pop(timeout=0.1) is None
    assert (await broker.pop(timeout=2)) is not None


async def test_dead_letter_removes_from_rotation(broker):
    await broker.enqueue(Task(run_id="poison"))
    task = await broker.pop(timeout=1)
    await broker.dead_letter(task, "max deliveries")
    assert await broker.pop(timeout=0.3) is None
    assert await broker.pending() == 0


async def test_in_process_broker_roundtrip():
    b = InProcessBroker()
    await b.enqueue(Task(run_id="r1", data={"resume": {"approved": True}}))
    task = await b.pop(timeout=1)
    assert task.data["resume"]["approved"] is True
    await b.retry(task, delay=0.05)
    await asyncio.sleep(0.1)
    again = await b.pop(timeout=1)
    assert again.delivery_count == 2
    await b.dead_letter(again, "nope")
    assert b.dead[0][1] == "nope"
