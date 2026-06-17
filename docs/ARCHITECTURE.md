# Architecture

This repo implements the two architectures from
[From POC to scale: long-running AI workflows](https://coldforge.me/blog/from-poc-to-scale-long-running-ai-workflows),
selectable with `--variant poc|prod`. The workflow definition
([`workflow.yaml`](../workflow.yaml)) is byte-identical across both, and across
both frameworks. That is the central claim: the definition is data; only the
runtime changes.

## The workflow

```mermaid
flowchart LR
    T((trigger)) --> classify["classify (det)"]
    classify -->|"category == 'incident'"| enrich["enrich (llm)"]
    classify --> fetch_refs["fetch_refs (det)"]
    enrich --> decide["decide (llm)"]
    fetch_refs --> decide
    decide -->|"confidence < 0.8"| review["review (human)"]
    decide -->|"confidence >= 0.8"| handoff["handoff (effect)"]
    review -->|approved| handoff
    style review stroke-dasharray: 6 4
    style handoff stroke:#e8590c,stroke-width:2px
```

Four node kinds, from the post: `det` (deterministic code), `llm` (one model
call, schema in, schema out), `human` (parks the run), `effect` (the outside
world can see it). Every node implements the same contract
([`src/common/nodes.py`](../src/common/nodes.py)):

```python
class Node(Protocol):
    kind: str
    def idempotency_key(self, inp: BaseModel, ctx: Context) -> str: ...
    async def run(self, inp: BaseModel, ctx: Context) -> BaseModel: ...
```

## The POC variant

```mermaid
flowchart LR
    T((trigger)) --> O
    subgraph O["orchestrator - single process"]
        G["graph definition + run state<br/>(in memory)"]
    end
    O -->|sync| M["model gateway"]
    O -->|fire and forget| E["side effects"]
    style E stroke:#e8590c,stroke-width:2px
```

One process owns the graph, the state, and the call stack
(`{langgraph,msaf}_app/poc.py`). In-memory state store, in-memory
checkpointer, model calls inline. It works - and the quietly chosen
constraints are doing the work. Run `demo run crash-mid-effect --variant poc`
and the run is gone, because the state died with the process.

## The prod variant

```mermaid
flowchart TB
    T((triggers)) --> S
    subgraph control["control plane"]
        S["scheduler<br/>(common/scheduling.py)"]
        D["graph definitions<br/>workflow.yaml, versioned"]
        ST[("durable state<br/>run, node, attempt")]
        TR["trace sink<br/>App Insights"]
    end
    subgraph data["data plane"]
        Q[["task queue<br/>at least once + DLQ"]]
        W["worker pool<br/>stateless, idempotent"]
    end
    subgraph ext["externals"]
        M["model gateway<br/>rate + budget + cache"]
        H["human review queue<br/>parks the run"]
        E["side effects<br/>+ compensations"]
    end
    S --> Q --> W
    S -.-> ST
    W -.-> ST
    W --> M
    W --> H
    W --> E
    H -->|review completion wakes| S
    style H stroke-dasharray: 6 4
    style E stroke:#e8590c,stroke-width:2px
```

- **Scheduler** (`demo scheduler`): accepts triggers (`POST /runs`), writes
  the run record, enqueues a task. Owns `POST /review` - review completion is
  an event that wakes a parked run. It never executes nodes, which is why one
  implementation serves both frameworks.
- **Task queue**: at-least-once with redelivery and a DLQ. Locally a sqlite
  file with visibility locks ([`common/queue.py`](../src/common/queue.py)),
  identical contract to the Service Bus path used on Azure.
- **Workers** (`demo worker`): stateless. Pop a task, advance the run through
  the framework runtime, ack only what finished. A dead worker never acks;
  the queue redelivers; the next worker resumes from the framework checkpoint.
- **Durable state** ([`common/state.py`](../src/common/state.py)): the
  intent/outcome ledger per `(run, node, attempt)`, the review queue, and the
  outbox standing in for the CRM.

## The execute loop

Every node execution, in both frameworks, goes through
[`common/executor.py`](../src/common/executor.py) - the loop from the post:

```
recorded outcome for this key?  -> return it (short-circuit)
effect node with dangling intent? -> query the world by the recorded
                                     request id; adopt the outcome if it landed
write intent
run the node
write outcome
```

The intent record is what turns "retry safe in the common case" into "retry
safe under crashes". `demo run crash-mid-effect` is the proof: the worker
dies between the effect landing and the outcome write; the redelivered task
finds the intent, queries the outbox by request id, and adopts the outcome
without firing the effect twice.

## Task granularity: a dial, not a doctrine

The post draws the queue carrying "execute node `n` of run `r` at attempt
`k`". This repo's tasks are coarser: "advance run `r`". Inside the worker,
the *framework* walks the graph (that's what it's for), checkpointing between
supersteps; per-node durability comes from the executor loop above.

Per-node tasks maximise horizontal fan-out (any worker can run any node of
any run) at the cost of reimplementing graph traversal in the scheduler.
Per-run tasks let the framework own traversal at the cost of coarser
scaling. The contracts that matter - durable state between nodes, idempotent
retries, parked reviews, replay - are identical under both granularities,
and the demo's scenarios exercise those contracts.

## Replay

`demo replay <run_id> --from decide` voids the outcomes of `decide` and
everything downstream, then re-enqueues the run on a fresh framework thread.
The re-walk short-circuits every node whose outcome survived (same input hash
-> same idempotency key -> recorded outcome returned, no new attempt), and
re-executes the voided ones. The trace keeps the full history: voided
attempts stay visible, attempt numbers stay monotonic.

## Tracing

Span names are node ids, so the trace tree *is* the graph. Locally,
`demo trace <run_id>` renders the same tree from the state store. On Azure,
OTel spans export to Application Insights and the portal shows the same
shape. The workflow definition is the schema for the trace.
