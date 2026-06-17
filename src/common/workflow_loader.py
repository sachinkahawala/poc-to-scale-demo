"""Parse workflow.yaml into a typed model.

The definition is data. Both framework variants load this same model and
build their own runtime from it; nothing here knows about LangGraph or MSAF.
"""

from __future__ import annotations

import ast
from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import BaseModel, Field, field_validator


class RetryPolicy(BaseModel):
    max: int = 1
    backoff: Literal["exponential", "jitter", "none"] = "none"

    def delay(self, attempt: int) -> float:
        """Seconds to wait before the given (1-based) attempt, capped."""
        if self.backoff == "none":
            return 0.0
        base = min(2 ** (attempt - 1), 30.0)
        if self.backoff == "jitter":
            # Deterministic jitter so traces are reproducible in the demo.
            return base * (0.5 + (attempt * 7 % 10) / 20)
        return base


class NodeDef(BaseModel):
    id: str
    kind: Literal["det", "llm", "human", "effect"]
    out: str | None = None
    model: str | None = None
    retry: RetryPolicy = Field(default_factory=RetryPolicy)
    target: str | None = None
    compensate: str | None = None
    queue: str | None = None
    sla_hours: int | None = None


class EdgeDef(BaseModel):
    from_: list[str] = Field(alias="from")
    to: str
    when: str | None = None

    model_config = {"populate_by_name": True}

    @field_validator("from_", mode="before")
    @classmethod
    def _listify(cls, v: Any) -> list[str]:
        return v if isinstance(v, list) else [v]


class Workflow(BaseModel):
    id: str
    version: int
    nodes: list[NodeDef]
    edges: list[EdgeDef]

    def node(self, node_id: str) -> NodeDef:
        for n in self.nodes:
            if n.id == node_id:
                return n
        raise KeyError(node_id)

    @property
    def entry(self) -> NodeDef:
        targets = {e.to for e in self.edges}
        roots = [n for n in self.nodes if n.id not in targets]
        if len(roots) != 1:
            raise ValueError(f"expected exactly one entry node, found {[n.id for n in roots]}")
        return roots[0]

    def successors(self, node_id: str) -> list[tuple[str, str | None]]:
        return [(e.to, e.when) for e in self.edges if node_id in e.from_]

    def parents(self, node_id: str) -> list[str]:
        out: list[str] = []
        for e in self.edges:
            if e.to == node_id:
                out.extend(e.from_)
        return out

    def descendants(self, node_id: str) -> set[str]:
        """node_id plus everything reachable from it - what a replay clears."""
        seen = {node_id}
        frontier = [node_id]
        while frontier:
            nxt = [to for nid in frontier for to, _ in self.successors(nid) if to not in seen]
            seen.update(nxt)
            frontier = nxt
        return seen

    def topo_order(self) -> list[str]:
        order: list[str] = []
        remaining = {n.id for n in self.nodes}
        while remaining:
            ready = sorted(
                nid for nid in remaining if all(p not in remaining for p in self.parents(nid))
            )
            if not ready:
                raise ValueError("workflow graph has a cycle")
            order.extend(ready)
            remaining.difference_update(ready)
        return order


def load_workflow(path: str | Path = "workflow.yaml") -> Workflow:
    with open(path) as f:
        return Workflow.model_validate(yaml.safe_load(f))


# --- Guard expressions ----------------------------------------------------------
# Edge `when` clauses are tiny boolean expressions evaluated against the source
# node's output, e.g. "confidence < 0.8" or "approved". Parsed with `ast` and
# restricted to comparisons, boolean ops, names, and constants - not eval().

_ALLOWED = (ast.Expression, ast.Compare, ast.BoolOp, ast.UnaryOp, ast.Not, ast.And, ast.Or,
            ast.Name, ast.Constant, ast.Load, ast.Eq, ast.NotEq, ast.Lt, ast.LtE, ast.Gt, ast.GtE)


def eval_guard(expr: str, output: dict[str, Any]) -> bool:
    tree = ast.parse(expr, mode="eval")
    for node in ast.walk(tree):
        if not isinstance(node, _ALLOWED):
            raise ValueError(f"guard {expr!r}: disallowed syntax {type(node).__name__}")

    def ev(node: ast.AST) -> Any:
        if isinstance(node, ast.Expression):
            return ev(node.body)
        if isinstance(node, ast.Constant):
            return node.value
        if isinstance(node, ast.Name):
            return output.get(node.id)
        if isinstance(node, ast.UnaryOp) and isinstance(node.op, ast.Not):
            return not ev(node.operand)
        if isinstance(node, ast.BoolOp):
            vals = [ev(v) for v in node.values]
            return all(vals) if isinstance(node.op, ast.And) else any(vals)
        if isinstance(node, ast.Compare):
            left = ev(node.left)
            for op, comparator in zip(node.ops, node.comparators, strict=True):
                right = ev(comparator)
                ok = {
                    ast.Eq: lambda a, b: a == b,
                    ast.NotEq: lambda a, b: a != b,
                    ast.Lt: lambda a, b: a < b,
                    ast.LtE: lambda a, b: a <= b,
                    ast.Gt: lambda a, b: a > b,
                    ast.GtE: lambda a, b: a >= b,
                }[type(op)](left, right)
                if not ok:
                    return False
                left = right
            return True
        raise ValueError(f"guard {expr!r}: unsupported node {type(node).__name__}")

    return bool(ev(tree))
