# Companion demo repo for "From POC to scale: long-running AI workflows"

## Context

The second blog post (`src/content/blog/from-poc-to-scale-long-running-ai-workflows.mdx`) argues a specific shape for long-running LLM workflows: workflows as typed graphs (`det` / `llm` / `human` / `effect`), a POC pattern that fuses definition and runtime into one process, and a production pattern that separates them via a scheduler, a task queue, stateless workers, durable state, a model gateway, and a human review queue. The post leans on diagrams and code snippets but stops short of letting a reader *run* the thing.

The companion repo's job is to make every concrete claim in that post executable: a reader clones it, runs a CLI scenario, and watches the same workflow survive crashes, retries, parking for review, and replay. The repo also has to be honest about how an engineer would actually build this today, which means not reinventing graph runtimes - it shows the same workflow implemented twice, once on **LangGraph** and once on **Microsoft Agent Framework**, both running against **Azure OpenAI** and deployable to **Azure** via IaC.

## What the demo must cover

Every concrete claim the post makes, with a scenario that exercises it:

| Blog claim | Demo coverage |
| --- | --- |
| Workflow as a typed graph of `det` / `llm` / `human` / `effect` nodes | The post's `case-triage` graph defined once in `workflow.yaml`, loaded by both framework variants |
| Definition is data, runtime is separate | YAML stays identical across POC and production variants of both frameworks |
| POC pattern | `poc/` variant per framework: single asyncio process, in-memory state, sync model calls |
| Production pattern | `prod/` variant per framework: scheduler + worker as separate deployables, durable state, queue-driven |
| `idempotency_key(input, ctx)` contract per node | Implemented as a small wrapper around each framework's node type |
| Intent + outcome state pattern that survives crashes | State store writes `intent` before the node touches the outside world, `outcome` after; a `crash-mid-effect` scenario proves it |
| Compensations for non-idempotent effects | `handoff` node ships with `compensate`; `compensation` scenario triggers rollback |
| Per-node typed retries with backoff | Framework-native retry policy on each node, exposed in `workflow.yaml` |
| Human review parks the run, event wakes it | LangGraph interrupt + resume; MS Agent Framework equivalent; CLI command to approve |
| Trace whose structure mirrors the graph | OTel spans named by node id, exported to Application Insights; `demo trace <run_id>` renders the same shape locally |
| Replay from a node with recorded inputs | `demo replay <run_id> --from <node>` clears outcomes from that node forward and re-enqueues |
| Model gateway (rate, budget, cache) | Single `llm_gateway` module wrapping Azure OpenAI; token-bucket rate limit per deployment, per-run budget cap, prompt caching enabled |

## Repo layout

```
poc-to-scale-demo/
  README.md                         # links back to the blog post; quick-start
  workflow.yaml                     # the case-triage graph from the post
  pyproject.toml                    # uv-managed; one project, two framework extras
  docker-compose.yaml               # local stack: postgres + service bus emulator
  .env.example
  infra/
    main.bicep                      # resource group, log analytics, app insights
    modules/
      containerapps.bicep           # CA environment + scheduler + worker apps
      postgres.bicep                # Flexible Server, private DNS
      servicebus.bicep              # namespace + queue + DLQ
      openai.bicep                  # AOAI account + model deployment
      keyvault.bicep                # secrets + managed identity bindings
    azure.yaml                      # `azd up` config wiring services to bicep
  src/
    common/                         # shared across both framework variants
      nodes.py                      # Node protocol, Context, typed I/O models
      state.py                      # StateStore: InMemory + Postgres impls
      queue.py                      # Broker: InProcess + ServiceBus impls
      llm_gateway.py                # AsyncAzureOpenAI wrapper, rate/budget/cache
      tracing.py                    # OTel setup, App Insights exporter
      workflow_loader.py            # parses workflow.yaml into a typed model
      scenarios.py                  # fault injection knobs honoured by nodes
    langgraph_app/
      poc.py                        # single-process StateGraph runner
      scheduler.py                  # enqueues node tasks; resumes parked runs
      worker.py                     # pops tasks; runs one node; writes state
      nodes/                        # classify / enrich / fetch_refs / decide / review / handoff
    msaf_app/                       # mirror of langgraph_app on MS Agent Framework
      ...
    cli/
      demo.py                       # entry point: run / approve / replay / trace / inspect
  scenarios/
    happy.yaml
    transient_failure.yaml          # forces enrich to fail twice then succeed
    crash_mid_effect.yaml           # kills worker between intent and outcome
    human_review.yaml               # forces confidence < 0.8
    compensation.yaml               # later node fails after handoff lands
    replay.yaml                     # finished run replayed from `decide`
  docs/
    ARCHITECTURE.md                 # the two diagrams from the post, annotated
    AZURE_DEPLOY.md                 # `azd up` walkthrough, cost notes, teardown
    LANGGRAPH_VS_MSAF.md            # honest side-by-side: what each framework gives you
  .github/workflows/
    ci.yaml                         # ruff + mypy + unit tests + bicep what-if
```

## Stack choices

**Language and runtime**: Python 3.12, `uv` for dependency management. Matches the post's snippets (Pydantic, `Protocol`, asyncio) and is the native language for both LangGraph and Microsoft Agent Framework.

**Agentic frameworks (two parallel implementations)**:
- **LangGraph**: `StateGraph` for the graph, the Postgres checkpointer for durable state, `interrupt()` for human review, built-in retry policies per node.
- **Microsoft Agent Framework**: workflow / process equivalents, native Azure OpenAI binding, checkpointing for durability, human-in-the-loop primitives.

Both variants implement the same `workflow.yaml`, the same `Node` protocol contract from `common/nodes.py`, and the same scenarios. The point is to let a reader compare ergonomics on identical ground.

**Storage and queue**:
- Local: SQLite (or Postgres in docker-compose) for state, in-process asyncio queue or the Service Bus emulator for tasks.
- Azure: Postgres Flexible Server for state, Service Bus queue (with DLQ) for tasks.

**Compute**: Azure Container Apps. Scheduler is one replica, worker scales 0 to N on Service Bus queue depth via KEDA. A Container App Job is used for one-shot CLI invocations (seed, replay, approve) so the same image runs everywhere.

**Model**: Azure OpenAI behind `common/llm_gateway.py`. The gateway owns rate limiting, per-run budget, and prompt caching. The default deployment is a cheap small model so a reader can run scenarios without surprise spend; the deployment name is a Bicep parameter.

**Observability**: OpenTelemetry from every component, exported to Application Insights. Trace span names mirror node ids so the trace tree visibly matches the graph - the post's claim made literal.

**Secrets and identity**: Key Vault for AOAI key, Postgres password, Service Bus connection string. Container Apps use managed identity to read from Key Vault.

**IaC**: Bicep, orchestrated by `azd`. One `azd up` provisions the full stack and deploys both framework variants as separate Container Apps so a reader can hit either.

## Scenarios the CLI ships with

```
demo run happy                       # clean run; classify -> enrich + fetch_refs -> decide -> handoff
demo run transient-failure           # enrich fails twice with TransientError; backoff retries succeed
demo run crash-mid-effect            # worker os._exit(1) between effect call and outcome write
demo run human-review                # decide returns confidence 0.6; run parks at review
demo run compensation                # node after handoff raises; handoff.compensate runs
demo approve <review_token>          # wakes the parked run from human-review
demo replay <run_id> --from decide   # clears outcomes >= decide, re-enqueues from decide
demo trace <run_id>                  # prints the trace tree, intent/outcome per node, attempt counts
demo inspect <run_id>                # raw state store dump for the run
```

Each scenario writes a structured trace log to stdout that a reader can scan to see exactly what the runtime did, then points at the same trace in App Insights when running on Azure. The `crash-mid-effect` scenario is the load-bearing demo - it's the moment the post's "intent + outcome" pattern earns its keep.

The `--framework langgraph|msaf` flag picks which implementation runs; default is `langgraph`. Same scenarios work against both.

## Critical files to write (representative, not exhaustive)

- `workflow.yaml` - lifted verbatim from the post's example, only addition is per-node `retry` and `compensate` keys.
- `src/common/nodes.py` - the `Node` protocol, `Context`, typed Pydantic I/O models per node id, the `idempotency_key` helper.
- `src/common/state.py` - `StateStore` abstract with `InMemoryStateStore` and `PostgresStateStore`; methods are `write_intent`, `write_outcome`, `outcome`, `clear_from`, `record_review`, `wake_review`.
- `src/common/queue.py` - `Broker` abstract with `InProcessBroker` and `ServiceBusBroker`; `enqueue`, `pop`, `retry(delay)`, `ack`, `dead_letter`.
- `src/common/llm_gateway.py` - `AsyncAzureOpenAI` wrapper with token-bucket rate limit, per-run budget, and a `cache_control: ephemeral` prompt caching path. Single place rate limit and budget live, matching the post.
- `src/{langgraph_app,msaf_app}/worker.py` - the execute loop from the post, ported to each framework, honouring scenario fault-injection flags.
- `src/cli/demo.py` - Typer or Click app; each subcommand maps to one row above.
- `infra/main.bicep` and modules - one resource group, idempotent, parameterised on environment name and AOAI model.
- `docs/LANGGRAPH_VS_MSAF.md` - the one piece of writing in the repo: a flat comparison of how each framework expresses the same claims from the post.

Nothing in this website codebase changes. This document is a specification for a separate repo.

## Out of scope (call out explicitly in the repo README)

- A web UI that animates the graph as it runs. The CLI trace and App Insights already cover this; a web UI is its own product.
- APIM in front of Azure OpenAI. Mentioned in `LANGGRAPH_VS_MSAF.md` as the next step for multi-tenant rate isolation; not deployed in the demo to keep cost and complexity sane.
- Multi-region or HA Postgres. Single Flexible Server with backups is enough to demonstrate durability.
- An actual CRM. The `handoff` effect writes to a local "outbox" table that exposes a queryable request id - same shape as the post's idempotent-effect example, none of the third-party plumbing.
- Auth on the CLI and on the review approval endpoint. Local-dev-only credentials; the repo flags this in big letters.

## Open decisions to confirm before building

1. **Both frameworks in one repo, or one repo each?** Recommend one repo with `langgraph_app/` and `msaf_app/` sharing `common/`. Smaller, easier to diff, but locks framework versions together.
2. **`azd` only, or also a `terraform/` flavour?** Recommend `azd` + Bicep only. Adding Terraform doubles maintenance for marginal reader benefit; mention Terraform as an exercise in docs.
3. **Local Service Bus emulator or just InProcessBroker locally?** Recommend InProcessBroker locally for the POC variants and Service Bus emulator (docker) for the production variants; Azure path uses the real Service Bus.
4. **Default AOAI model?** Recommend the cheapest currently available small model (named via Bicep parameter so it can move without code changes). Reader can override.
5. **What does "approve a review" look like?** Recommend a CLI command that posts to the scheduler's HTTP `/review` endpoint locally and to a private Container App ingress on Azure. Simplest is fine.

## Verification

The repo is "done" when each of these passes on a clean clone:

1. `uv sync && docker compose up -d` then `uv run demo run happy --framework langgraph` finishes; `demo trace <run_id>` shows every node with one attempt and recorded outcomes.
2. `demo run transient-failure` shows `enrich` with three attempts in the trace, final outcome successful, total retries match the configured policy.
3. `demo run crash-mid-effect` exits non-zero on first invocation (worker dies); re-running `demo worker` (or scheduler auto-retry) completes the run and the trace shows two attempts for `handoff`, the second one short-circuiting on the existing intent.
4. `demo run human-review` parks; `demo inspect` shows a `review_pending` row; `demo approve <token>` wakes the run and it completes.
5. `demo replay <run_id> --from decide` reruns from `decide` and produces a new trace whose pre-`decide` nodes are unchanged (same outcomes, same attempt numbers) and post-`decide` nodes show new attempts.
6. Switch `--framework msaf` and repeat 1-5. Behaviour is identical; only ergonomics differ.
7. `azd up` provisions and deploys; the same scenarios pass against the Azure stack. App Insights shows traces whose span tree matches the graph.
8. `azd down` tears everything down without leaving paid resources behind.
9. CI runs ruff, mypy, unit tests, and `bicep build` / `az deployment what-if` against the IaC.
