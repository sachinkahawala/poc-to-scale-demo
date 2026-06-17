"""Durable run state: intent before the world is touched, outcome after.

Three implementations of one contract:
  InMemoryStateStore - the POC variant. State dies with the process (the point).
  SqliteStateStore   - durable, zero-dependency local default.
  PostgresStateStore - what the Azure deployment uses; docker-compose locally.

The outbox table doubles as the demo's "CRM": `handoff` writes a case row
keyed by its idempotency request_id, so a retry can query whether the effect
already landed - the post's sequence diagram, made queryable.
"""

from __future__ import annotations

import json
import secrets
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any


def _now() -> str:
    return datetime.now(UTC).isoformat()


@dataclass
class Run:
    run_id: str
    workflow_id: str
    workflow_version: int
    framework: str
    variant: str
    scenario: str
    status: str  # running | parked | completed | failed | compensated | lost
    input: dict[str, Any]
    error: str | None = None
    created_at: str = field(default_factory=_now)
    updated_at: str = field(default_factory=_now)


@dataclass
class NodeAttempt:
    run_id: str
    node_id: str
    attempt: int
    key: str
    inp: dict[str, Any]
    intent_at: str
    outcome: dict[str, Any] | None = None
    outcome_at: str | None = None
    error: str | None = None
    voided: bool = False
    recovered_from: int | None = None

    @property
    def status(self) -> str:
        if self.voided:
            return "voided"
        if self.outcome is not None:
            return "done"
        if self.error is not None:
            return "retrying"
        return "intent"  # intent written, no outcome: in flight, or a crash


@dataclass
class Review:
    token: str
    run_id: str
    node_id: str
    payload: dict[str, Any]
    status: str  # pending | approved | rejected
    created_at: str
    resolved_at: str | None = None
    resolution: dict[str, Any] | None = None


@dataclass
class OutboxRow:
    request_id: str
    run_id: str
    operation: str
    payload: dict[str, Any]
    external_id: str
    created_at: str
    cancelled: bool = False
    cancel_reason: str | None = None


class StateStore:
    """The contract. Async because the real implementations talk to a database."""

    async def setup(self) -> None: ...
    async def close(self) -> None: ...

    # runs
    async def create_run(self, run: Run) -> None:
        raise NotImplementedError

    async def get_run(self, run_id: str) -> Run | None:
        raise NotImplementedError

    async def set_run_status(self, run_id: str, status: str, error: str | None = None) -> None:
        raise NotImplementedError

    async def list_runs(self, limit: int = 20) -> list[Run]:
        raise NotImplementedError

    # node attempts: intent + outcome
    async def next_attempt(self, run_id: str, node_id: str) -> int:
        raise NotImplementedError

    async def write_intent(
        self, run_id: str, node_id: str, attempt: int, key: str, inp: dict[str, Any]
    ) -> None:
        raise NotImplementedError

    async def write_outcome(
        self,
        run_id: str,
        node_id: str,
        attempt: int,
        out: dict[str, Any],
        recovered_from: int | None = None,
    ) -> None:
        raise NotImplementedError

    async def mark_error(self, run_id: str, node_id: str, attempt: int, error: str) -> None:
        raise NotImplementedError

    async def outcome(self, run_id: str, node_id: str, key: str) -> NodeAttempt | None:
        """The recorded outcome for this exact piece of work, if any."""
        raise NotImplementedError

    async def dangling_intent(self, run_id: str, node_id: str) -> NodeAttempt | None:
        """Latest attempt that wrote intent but never an outcome - a crash scar."""
        raise NotImplementedError

    async def attempts(self, run_id: str) -> list[NodeAttempt]:
        raise NotImplementedError

    async def clear_from(self, run_id: str, node_ids: set[str]) -> int:
        """Void outcomes for these nodes (replay). History stays, voided."""
        raise NotImplementedError

    # human review
    async def record_review(self, run_id: str, node_id: str, payload: dict[str, Any]) -> str:
        raise NotImplementedError

    async def get_review(self, token: str) -> Review | None:
        raise NotImplementedError

    async def pending_review(self, run_id: str) -> Review | None:
        raise NotImplementedError

    async def wake_review(
        self, token: str, approved: bool, reviewer: str, note: str
    ) -> Review:
        raise NotImplementedError

    # outbox (the demo's stand-in CRM)
    async def outbox_put(
        self, request_id: str, run_id: str, operation: str, payload: dict[str, Any]
    ) -> tuple[OutboxRow, bool]:
        """Idempotent insert. Returns (row, created). Same request_id -> same row."""
        raise NotImplementedError

    async def outbox_find(self, request_id: str) -> OutboxRow | None:
        raise NotImplementedError

    async def outbox_cancel(self, external_id: str, reason: str) -> bool:
        raise NotImplementedError

    async def list_outbox(self, run_id: str) -> list[OutboxRow]:
        raise NotImplementedError


# --- In memory -------------------------------------------------------------------


class InMemoryStateStore(StateStore):
    def __init__(self) -> None:
        self.runs: dict[str, Run] = {}
        self.node_attempts: dict[tuple[str, str, int], NodeAttempt] = {}
        self.reviews: dict[str, Review] = {}
        self.outbox: dict[str, OutboxRow] = {}

    async def create_run(self, run: Run) -> None:
        self.runs[run.run_id] = run

    async def get_run(self, run_id: str) -> Run | None:
        return self.runs.get(run_id)

    async def set_run_status(self, run_id: str, status: str, error: str | None = None) -> None:
        run = self.runs[run_id]
        run.status, run.error, run.updated_at = status, error, _now()

    async def list_runs(self, limit: int = 20) -> list[Run]:
        return sorted(self.runs.values(), key=lambda r: r.created_at, reverse=True)[:limit]

    async def next_attempt(self, run_id: str, node_id: str) -> int:
        prior = [a for (r, n, _), a in self.node_attempts.items() if r == run_id and n == node_id]
        return max((a.attempt for a in prior), default=0) + 1

    async def write_intent(
        self, run_id: str, node_id: str, attempt: int, key: str, inp: dict[str, Any]
    ) -> None:
        self.node_attempts.setdefault(
            (run_id, node_id, attempt),
            NodeAttempt(run_id, node_id, attempt, key, inp, intent_at=_now()),
        )

    async def write_outcome(
        self,
        run_id: str,
        node_id: str,
        attempt: int,
        out: dict[str, Any],
        recovered_from: int | None = None,
    ) -> None:
        a = self.node_attempts[(run_id, node_id, attempt)]
        a.outcome, a.outcome_at, a.recovered_from = out, _now(), recovered_from

    async def mark_error(self, run_id: str, node_id: str, attempt: int, error: str) -> None:
        self.node_attempts[(run_id, node_id, attempt)].error = error

    async def outcome(self, run_id: str, node_id: str, key: str) -> NodeAttempt | None:
        for a in self.node_attempts.values():
            if (a.run_id, a.node_id, a.key) == (run_id, node_id, key) and a.outcome is not None:
                if not a.voided:
                    return a
        return None

    async def dangling_intent(self, run_id: str, node_id: str) -> NodeAttempt | None:
        candidates = [
            a
            for a in self.node_attempts.values()
            if a.run_id == run_id and a.node_id == node_id and not a.voided
            and a.outcome is None
        ]
        return max(candidates, key=lambda a: a.attempt, default=None)

    async def attempts(self, run_id: str) -> list[NodeAttempt]:
        rows = [a for a in self.node_attempts.values() if a.run_id == run_id]
        return sorted(rows, key=lambda a: (a.intent_at, a.node_id, a.attempt))

    async def clear_from(self, run_id: str, node_ids: set[str]) -> int:
        n = 0
        for a in self.node_attempts.values():
            if a.run_id == run_id and a.node_id in node_ids and not a.voided:
                a.voided = True
                n += 1
        return n

    async def record_review(self, run_id: str, node_id: str, payload: dict[str, Any]) -> str:
        token = secrets.token_hex(6)
        self.reviews[token] = Review(token, run_id, node_id, payload, "pending", _now())
        return token

    async def get_review(self, token: str) -> Review | None:
        return self.reviews.get(token)

    async def pending_review(self, run_id: str) -> Review | None:
        for r in self.reviews.values():
            if r.run_id == run_id and r.status == "pending":
                return r
        return None

    async def wake_review(self, token: str, approved: bool, reviewer: str, note: str) -> Review:
        r = self.reviews[token]
        if r.status != "pending":
            raise ValueError(f"review {token} already {r.status}")
        r.status = "approved" if approved else "rejected"
        r.resolved_at = _now()
        r.resolution = {"approved": approved, "reviewer": reviewer, "note": note}
        return r

    async def outbox_put(
        self, request_id: str, run_id: str, operation: str, payload: dict[str, Any]
    ) -> tuple[OutboxRow, bool]:
        if request_id in self.outbox:
            return self.outbox[request_id], False
        row = OutboxRow(
            request_id, run_id, operation, payload,
            external_id=f"CRM-{secrets.token_hex(4)}", created_at=_now(),
        )
        self.outbox[request_id] = row
        return row, True

    async def outbox_find(self, request_id: str) -> OutboxRow | None:
        return self.outbox.get(request_id)

    async def outbox_cancel(self, external_id: str, reason: str) -> bool:
        for row in self.outbox.values():
            if row.external_id == external_id:
                row.cancelled, row.cancel_reason = True, reason
                return True
        return False

    async def list_outbox(self, run_id: str) -> list[OutboxRow]:
        return [r for r in self.outbox.values() if r.run_id == run_id]


# --- SQL (sqlite + postgres share everything but placeholders and connections) ----

_SCHEMA = """
CREATE TABLE IF NOT EXISTS runs (
    run_id TEXT PRIMARY KEY,
    workflow_id TEXT NOT NULL,
    workflow_version INTEGER NOT NULL,
    framework TEXT NOT NULL,
    variant TEXT NOT NULL,
    scenario TEXT NOT NULL,
    status TEXT NOT NULL,
    input TEXT NOT NULL,
    error TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS node_attempts (
    run_id TEXT NOT NULL,
    node_id TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    key TEXT NOT NULL,
    inp TEXT NOT NULL,
    intent_at TEXT NOT NULL,
    outcome TEXT,
    outcome_at TEXT,
    error TEXT,
    voided INTEGER NOT NULL DEFAULT 0,
    recovered_from INTEGER,
    PRIMARY KEY (run_id, node_id, attempt)
);
CREATE TABLE IF NOT EXISTS reviews (
    token TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    node_id TEXT NOT NULL,
    payload TEXT NOT NULL,
    status TEXT NOT NULL,
    created_at TEXT NOT NULL,
    resolved_at TEXT,
    resolution TEXT
);
CREATE TABLE IF NOT EXISTS outbox (
    request_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    operation TEXT NOT NULL,
    payload TEXT NOT NULL,
    external_id TEXT NOT NULL,
    created_at TEXT NOT NULL,
    cancelled INTEGER NOT NULL DEFAULT 0,
    cancel_reason TEXT
);
"""


class _SQLStateStore(StateStore):
    """Shared SQL logic. Subclasses provide _exec/_fetch and a placeholder style."""

    placeholder = "?"

    def _q(self, sql: str) -> str:
        return sql if self.placeholder == "?" else sql.replace("?", self.placeholder)

    async def _exec(self, sql: str, params: tuple = ()) -> None:
        raise NotImplementedError

    async def _fetch(self, sql: str, params: tuple = ()) -> list[tuple]:
        raise NotImplementedError

    # -- runs
    async def create_run(self, run: Run) -> None:
        await self._exec(
            self._q(
                "INSERT INTO runs VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
            ),
            (
                run.run_id, run.workflow_id, run.workflow_version, run.framework,
                run.variant, run.scenario, run.status, json.dumps(run.input),
                run.error, run.created_at, run.updated_at,
            ),
        )

    @staticmethod
    def _run_from(row: tuple) -> Run:
        return Run(
            run_id=row[0], workflow_id=row[1], workflow_version=row[2], framework=row[3],
            variant=row[4], scenario=row[5], status=row[6], input=json.loads(row[7]),
            error=row[8], created_at=row[9], updated_at=row[10],
        )

    async def get_run(self, run_id: str) -> Run | None:
        rows = await self._fetch(self._q("SELECT * FROM runs WHERE run_id = ?"), (run_id,))
        return self._run_from(rows[0]) if rows else None

    async def set_run_status(self, run_id: str, status: str, error: str | None = None) -> None:
        await self._exec(
            self._q("UPDATE runs SET status = ?, error = ?, updated_at = ? WHERE run_id = ?"),
            (status, error, _now(), run_id),
        )

    async def list_runs(self, limit: int = 20) -> list[Run]:
        rows = await self._fetch(
            self._q("SELECT * FROM runs ORDER BY created_at DESC LIMIT ?"), (limit,)
        )
        return [self._run_from(r) for r in rows]

    # -- node attempts
    async def next_attempt(self, run_id: str, node_id: str) -> int:
        rows = await self._fetch(
            self._q(
                "SELECT COALESCE(MAX(attempt), 0) FROM node_attempts "
                "WHERE run_id = ? AND node_id = ?"
            ),
            (run_id, node_id),
        )
        return int(rows[0][0]) + 1

    async def write_intent(
        self, run_id: str, node_id: str, attempt: int, key: str, inp: dict[str, Any]
    ) -> None:
        existing = await self._fetch(
            self._q(
                "SELECT 1 FROM node_attempts WHERE run_id = ? AND node_id = ? AND attempt = ?"
            ),
            (run_id, node_id, attempt),
        )
        if existing:
            return  # intent is write-once: the first record of "I am about to do this" wins
        await self._exec(
            self._q(
                "INSERT INTO node_attempts "
                "(run_id, node_id, attempt, key, inp, intent_at) VALUES (?, ?, ?, ?, ?, ?)"
            ),
            (run_id, node_id, attempt, key, json.dumps(inp), _now()),
        )

    async def write_outcome(
        self,
        run_id: str,
        node_id: str,
        attempt: int,
        out: dict[str, Any],
        recovered_from: int | None = None,
    ) -> None:
        await self._exec(
            self._q(
                "UPDATE node_attempts SET outcome = ?, outcome_at = ?, recovered_from = ? "
                "WHERE run_id = ? AND node_id = ? AND attempt = ?"
            ),
            (json.dumps(out), _now(), recovered_from, run_id, node_id, attempt),
        )

    async def mark_error(self, run_id: str, node_id: str, attempt: int, error: str) -> None:
        await self._exec(
            self._q(
                "UPDATE node_attempts SET error = ? "
                "WHERE run_id = ? AND node_id = ? AND attempt = ?"
            ),
            (error, run_id, node_id, attempt),
        )

    @staticmethod
    def _attempt_from(row: tuple) -> NodeAttempt:
        return NodeAttempt(
            run_id=row[0], node_id=row[1], attempt=row[2], key=row[3],
            inp=json.loads(row[4]), intent_at=row[5],
            outcome=json.loads(row[6]) if row[6] else None, outcome_at=row[7],
            error=row[8], voided=bool(row[9]), recovered_from=row[10],
        )

    async def outcome(self, run_id: str, node_id: str, key: str) -> NodeAttempt | None:
        rows = await self._fetch(
            self._q(
                "SELECT * FROM node_attempts WHERE run_id = ? AND node_id = ? AND key = ? "
                "AND outcome IS NOT NULL AND voided = 0 ORDER BY attempt DESC LIMIT 1"
            ),
            (run_id, node_id, key),
        )
        return self._attempt_from(rows[0]) if rows else None

    async def dangling_intent(self, run_id: str, node_id: str) -> NodeAttempt | None:
        rows = await self._fetch(
            self._q(
                "SELECT * FROM node_attempts WHERE run_id = ? AND node_id = ? "
                "AND outcome IS NULL AND voided = 0 ORDER BY attempt DESC LIMIT 1"
            ),
            (run_id, node_id),
        )
        return self._attempt_from(rows[0]) if rows else None

    async def attempts(self, run_id: str) -> list[NodeAttempt]:
        rows = await self._fetch(
            self._q(
                "SELECT * FROM node_attempts WHERE run_id = ? ORDER BY intent_at, attempt"
            ),
            (run_id,),
        )
        return [self._attempt_from(r) for r in rows]

    async def clear_from(self, run_id: str, node_ids: set[str]) -> int:
        n = 0
        for node_id in node_ids:
            rows = await self._fetch(
                self._q(
                    "SELECT COUNT(*) FROM node_attempts "
                    "WHERE run_id = ? AND node_id = ? AND voided = 0"
                ),
                (run_id, node_id),
            )
            n += int(rows[0][0])
            await self._exec(
                self._q(
                    "UPDATE node_attempts SET voided = 1 WHERE run_id = ? AND node_id = ?"
                ),
                (run_id, node_id),
            )
        return n

    # -- reviews
    async def record_review(self, run_id: str, node_id: str, payload: dict[str, Any]) -> str:
        token = secrets.token_hex(6)
        await self._exec(
            self._q(
                "INSERT INTO reviews (token, run_id, node_id, payload, status, created_at) "
                "VALUES (?, ?, ?, ?, 'pending', ?)"
            ),
            (token, run_id, node_id, json.dumps(payload), _now()),
        )
        return token

    @staticmethod
    def _review_from(row: tuple) -> Review:
        return Review(
            token=row[0], run_id=row[1], node_id=row[2], payload=json.loads(row[3]),
            status=row[4], created_at=row[5], resolved_at=row[6],
            resolution=json.loads(row[7]) if row[7] else None,
        )

    async def get_review(self, token: str) -> Review | None:
        rows = await self._fetch(self._q("SELECT * FROM reviews WHERE token = ?"), (token,))
        return self._review_from(rows[0]) if rows else None

    async def pending_review(self, run_id: str) -> Review | None:
        rows = await self._fetch(
            self._q(
                "SELECT * FROM reviews WHERE run_id = ? AND status = 'pending' "
                "ORDER BY created_at DESC LIMIT 1"
            ),
            (run_id,),
        )
        return self._review_from(rows[0]) if rows else None

    async def wake_review(self, token: str, approved: bool, reviewer: str, note: str) -> Review:
        review = await self.get_review(token)
        if review is None:
            raise KeyError(f"no review with token {token}")
        if review.status != "pending":
            raise ValueError(f"review {token} already {review.status}")
        resolution = {"approved": approved, "reviewer": reviewer, "note": note}
        await self._exec(
            self._q(
                "UPDATE reviews SET status = ?, resolved_at = ?, resolution = ? "
                "WHERE token = ?"
            ),
            ("approved" if approved else "rejected", _now(), json.dumps(resolution), token),
        )
        return (await self.get_review(token))  # type: ignore[return-value]

    # -- outbox
    async def outbox_put(
        self, request_id: str, run_id: str, operation: str, payload: dict[str, Any]
    ) -> tuple[OutboxRow, bool]:
        existing = await self.outbox_find(request_id)
        if existing:
            return existing, False
        row = OutboxRow(
            request_id, run_id, operation, payload,
            external_id=f"CRM-{secrets.token_hex(4)}", created_at=_now(),
        )
        await self._exec(
            self._q(
                "INSERT INTO outbox (request_id, run_id, operation, payload, external_id, "
                "created_at) VALUES (?, ?, ?, ?, ?, ?)"
            ),
            (row.request_id, row.run_id, row.operation, json.dumps(row.payload),
             row.external_id, row.created_at),
        )
        return row, True

    @staticmethod
    def _outbox_from(row: tuple) -> OutboxRow:
        return OutboxRow(
            request_id=row[0], run_id=row[1], operation=row[2], payload=json.loads(row[3]),
            external_id=row[4], created_at=row[5], cancelled=bool(row[6]), cancel_reason=row[7],
        )

    async def outbox_find(self, request_id: str) -> OutboxRow | None:
        rows = await self._fetch(
            self._q("SELECT * FROM outbox WHERE request_id = ?"), (request_id,)
        )
        return self._outbox_from(rows[0]) if rows else None

    async def outbox_cancel(self, external_id: str, reason: str) -> bool:
        rows = await self._fetch(
            self._q("SELECT request_id FROM outbox WHERE external_id = ?"), (external_id,)
        )
        if not rows:
            return False
        await self._exec(
            self._q("UPDATE outbox SET cancelled = 1, cancel_reason = ? WHERE external_id = ?"),
            (reason, external_id),
        )
        return True

    async def list_outbox(self, run_id: str) -> list[OutboxRow]:
        rows = await self._fetch(
            self._q("SELECT * FROM outbox WHERE run_id = ? ORDER BY created_at"), (run_id,)
        )
        return [self._outbox_from(r) for r in rows]


class SqliteStateStore(_SQLStateStore):
    def __init__(self, path: str) -> None:
        self.path = path
        self._db: Any = None

    async def setup(self) -> None:
        import aiosqlite

        self._db = await aiosqlite.connect(self.path)
        await self._db.execute("PRAGMA journal_mode=WAL")
        await self._db.execute("PRAGMA busy_timeout=10000")
        await self._db.executescript(_SCHEMA)
        await self._db.commit()

    async def close(self) -> None:
        if self._db:
            await self._db.close()

    async def _exec(self, sql: str, params: tuple = ()) -> None:
        await self._db.execute(sql, params)
        await self._db.commit()

    async def _fetch(self, sql: str, params: tuple = ()) -> list[tuple]:
        cursor = await self._db.execute(sql, params)
        return [tuple(r) for r in await cursor.fetchall()]


class PostgresStateStore(_SQLStateStore):
    placeholder = "%s"

    def __init__(self, dsn: str) -> None:
        self.dsn = dsn
        self._conn: Any = None

    async def setup(self) -> None:
        import psycopg

        self._conn = await psycopg.AsyncConnection.connect(self.dsn, autocommit=True)
        # voided/cancelled are INTEGER 0/1 in the shared SQL; BOOLEAN would also work
        # but keeping one schema and one set of queries beats database-native types here.
        for stmt in _SCHEMA.split(";"):
            if stmt.strip():
                await self._conn.execute(stmt)

    async def close(self) -> None:
        if self._conn:
            await self._conn.close()

    async def _exec(self, sql: str, params: tuple = ()) -> None:
        await self._conn.execute(sql, params)

    async def _fetch(self, sql: str, params: tuple = ()) -> list[tuple]:
        cur = await self._conn.execute(sql, params)
        return [tuple(r) for r in await cur.fetchall()]
