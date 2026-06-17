# LangGraph vs Microsoft Agent Framework, on identical ground

Both variants implement the same `workflow.yaml`, the same `Node` protocol,
the same scenarios, through the same execute loop
([`common/executor.py`](../src/common/executor.py)). What differs is purely
how each framework expresses orchestration. That makes the comparison unusually
clean: every row below is the same behaviour, demonstrably passing the same
scenario, written twice.

Versions compared: `langgraph` 1.2.x, `agent-framework-core` 1.8.x (Python).

| Claim from the post | LangGraph | Microsoft Agent Framework |
| --- | --- | --- |
| Graph from definition | `StateGraph` + `add_node`/`add_edge`/`add_conditional_edges` | `WorkflowBuilder` + `Executor` classes + `add_edge(condition=...)` |
| Typed nodes | plain async functions over a shared state dict | `Executor` subclasses with `@handler`-decorated methods; types introspected from signatures |
| Join (enrich + fetch_refs → decide) | `add_node(..., defer=True)`: node waits for all *active* branches | `add_fan_in_edges`: target receives `list[...]` - but waits for **every** source |
| Conditional branch | router function on the source returns next node(s) | `condition=` callable per edge |
| Optional branch into a join | works out of the box (inactive branch just doesn't fire; defer ignores it) | fan-in starves if a source never delivers; the skipped branch must forward the state untouched ([`msaf_app/graph.py`](../src/msaf_app/graph.py), `skip_when`) |
| Per-node typed retries | native: `RetryPolicy(retry_on=TransientError, max_attempts, jitter, ...)` per node | none; the executor wrapper applies `workflow.yaml`'s policy in a loop |
| Durable state between nodes | checkpointers: `MemorySaver`, sqlite, **Postgres** (`langgraph-checkpoint-postgres`) | `CheckpointStorage`: in-memory and **file** in core; database-backed is bring-your-own |
| Park for human review | `interrupt(payload)` inside the node; graph raises, checkpoint records the wait | `ctx.request_info(payload, type)` + a separate `@response_handler` method |
| Wake the parked run | re-invoke with `Command(resume=value)` on the same thread | re-run with `responses={request_id: value}` + `checkpoint_id` |
| Resume after a crash | invoke with `None` on the same thread: re-enters at the last checkpoint | re-run with the latest `checkpoint_id` |
| Replay from a node | fresh `thread_id`, same run id; recorded outcomes short-circuit | fresh workflow `name`, same run id; identical mechanism |

## What that felt like to build

**LangGraph** maps onto the post's model with very little adapter code. The
graph builder ([`langgraph_app/graph.py`](../src/langgraph_app/graph.py)) is
~90 lines and almost entirely a transcription of `workflow.yaml`. `defer=True`
and per-node `RetryPolicy` meant the join and retry rows of the table cost
nothing. `interrupt()`/`Command(resume=...)` is terse but implicit - it works
by raising through your node function, which you have to know.

**MSAF** wants nodes to be classes (`Executor` with typed handlers), which is
more ceremony per node but makes the message types explicit - the fan-in
handler literally receives `list[dict]`, no guessing. Two places needed real
work that LangGraph gave us for free: the optional-branch-into-fan-in case,
and per-node retries. One place needed care: MSAF introspects handler
signatures at decoration time, so `from __future__ import annotations`
breaks `@response_handler` (annotations must be real objects, not strings).
`request_info`/`response_handler` is more explicit than `interrupt()` - the
park and the resume are two visibly separate code paths with a correlation
id, which is arguably the more honest shape for a distributed system.

**Durability differs more than the table suggests.** LangGraph's Postgres
checkpointer makes the framework's own state durable. MSAF core gives you
file storage; on an ephemeral container that means a crashed worker may lose
its checkpoint. This demo deliberately doesn't paper over that: recovery
correctness comes from the intent/outcome ledger, not the checkpoint. If the
checkpoint is gone, the redelivered task re-walks the graph from the start
and every completed node short-circuits on its recorded outcome
([`msaf_app/checkpoint.py`](../src/msaf_app/checkpoint.py)). The checkpoint
is an optimisation; the ledger is the guarantee. That division of labour is
the post's argument in miniature.

## What neither framework gives you

Everything in `src/common/` exists because no graph runtime provides it:

- the **intent/outcome ledger** and the effect-recovery arm (query the world
  by request id after a crash)
- **compensations** for non-idempotent effects
- the **model gateway** - rate limiting, per-run budget, deployment mapping
- the **task queue** between scheduler and workers (both frameworks are
  in-process runtimes; the at-least-once distribution layer is yours)
- **replay** as a first-class operation over recorded inputs

That's not a criticism - it's the boundary. The framework owns traversal;
the durability of your workflow's relationship with the outside world is
your job either way.

## What's next, on Azure

- **APIM in front of Azure OpenAI** is the natural next step once several
  workflows (or tenants) share deployments: per-subscription rate isolation,
  token metering, and provider failover move out of `llm_gateway.py` into
  policy. Not deployed here - it roughly doubles the infra for one demo.
- **Terraform**: the IaC here is Bicep + azd. Porting `infra/` to Terraform
  is a well-bounded exercise for the reader; the resource graph is small on
  purpose.
