"""StateStore contract tests, run against the in-memory and sqlite stores.
(PostgresStateStore shares every line of SQL with sqlite via _SQLStateStore;
it gets covered by running the scenarios against docker-compose.)"""

import pytest

from common.state import InMemoryStateStore, Run, SqliteStateStore


@pytest.fixture(params=["memory", "sqlite"])
async def store(request, tmp_path):
    if request.param == "memory":
        s = InMemoryStateStore()
    else:
        s = SqliteStateStore(str(tmp_path / "state.db"))
    await s.setup()
    yield s
    await s.close()


def _run(run_id="run-1") -> Run:
    return Run(
        run_id=run_id, workflow_id="case-triage", workflow_version=3,
        framework="langgraph", variant="prod", scenario="happy",
        status="running", input={"case_id": "CASE-1"},
    )


async def test_run_lifecycle(store):
    await store.create_run(_run())
    run = await store.get_run("run-1")
    assert run.status == "running"
    await store.set_run_status("run-1", "failed", "boom")
    run = await store.get_run("run-1")
    assert (run.status, run.error) == ("failed", "boom")
    assert await store.get_run("nope") is None


async def test_intent_then_outcome(store):
    await store.write_intent("run-1", "classify", 1, "k1", {"x": 1})
    assert await store.outcome("run-1", "classify", "k1") is None
    dangling = await store.dangling_intent("run-1", "classify")
    assert dangling is not None and dangling.attempt == 1

    await store.write_outcome("run-1", "classify", 1, {"y": 2})
    recorded = await store.outcome("run-1", "classify", "k1")
    assert recorded.outcome == {"y": 2}
    assert await store.dangling_intent("run-1", "classify") is None


async def test_intent_is_write_once(store):
    await store.write_intent("run-1", "n", 1, "k1", {"first": True})
    await store.write_intent("run-1", "n", 1, "k1", {"second": True})
    attempts = await store.attempts("run-1")
    assert len(attempts) == 1 and attempts[0].inp == {"first": True}


async def test_attempt_numbering_is_monotonic(store):
    assert await store.next_attempt("run-1", "n") == 1
    await store.write_intent("run-1", "n", 1, "k", {})
    assert await store.next_attempt("run-1", "n") == 2
    await store.write_intent("run-1", "n", 2, "k", {})
    await store.clear_from("run-1", {"n"})
    # voided attempts still hold their numbers
    assert await store.next_attempt("run-1", "n") == 3


async def test_clear_from_voids_outcomes(store):
    await store.write_intent("run-1", "decide", 1, "k1", {})
    await store.write_outcome("run-1", "decide", 1, {"action": "resolve"})
    await store.write_intent("run-1", "classify", 1, "k2", {})
    await store.write_outcome("run-1", "classify", 1, {"category": "incident"})

    cleared = await store.clear_from("run-1", {"decide"})
    assert cleared == 1
    assert await store.outcome("run-1", "decide", "k1") is None
    assert (await store.outcome("run-1", "classify", "k2")) is not None
    voided = [a for a in await store.attempts("run-1") if a.voided]
    assert [a.node_id for a in voided] == ["decide"]


async def test_reviews(store):
    token = await store.record_review("run-1", "review", {"thread": "run-1"})
    pending = await store.pending_review("run-1")
    assert pending.token == token and pending.status == "pending"

    review = await store.wake_review(token, True, "alice", "lgtm")
    assert review.status == "approved" and review.resolution["reviewer"] == "alice"
    assert await store.pending_review("run-1") is None
    with pytest.raises(ValueError):
        await store.wake_review(token, True, "bob", "again")


async def test_outbox_idempotency(store):
    row1, created1 = await store.outbox_put("req-1", "run-1", "crm.create_case", {"a": 1})
    row2, created2 = await store.outbox_put("req-1", "run-1", "crm.create_case", {"a": 1})
    assert created1 and not created2
    assert row1.external_id == row2.external_id

    assert await store.outbox_cancel(row1.external_id, "rolled back")
    cancelled = await store.outbox_find("req-1")
    assert cancelled.cancelled and cancelled.cancel_reason == "rolled back"
    assert not await store.outbox_cancel("CRM-nope", "x")
