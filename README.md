# From POC to scale: the runnable version

Companion repo for [From POC to scale: long-running AI workflows](https://coldforge.me/blog/from-poc-to-scale-long-running-ai-workflows).

The post argues that a long-running LLM workflow should be a **typed graph** (`det` / `llm` / `human` / `effect` nodes) whose definition is data, run by a runtime that treats failure as the normal case: durable intent + outcome state, idempotency keys, typed retries, compensations, parked human reviews, and first-class replay. This repo makes every one of those claims executable. You clone it, run a CLI scenario, and watch the same workflow survive a crash, retry with backoff, park for a human, and replay from the middle.

It is also honest about how you'd build this today: the same `workflow.yaml` is implemented twice, once on [LangGraph](https://github.com/langchain-ai/langgraph) and once on [Microsoft Agent Framework](https://github.com/microsoft/agent-framework), both calling Azure OpenAI, both deployable to Azure with one `azd up`.

> The post's `workflow.yaml` names models abstractly; this repo's [`workflow.yaml`](workflow.yaml) uses Azure OpenAI model names since that's what it runs against. The gateway maps model names to deployments via env vars - the definition stays data.

## Quick start (no Azure, no Docker, no spend)

Requires [uv](https://docs.astral.sh/uv/). Without Azure OpenAI credentials the model gateway runs in a deterministic stub mode, so everything below works offline.

```bash
uv sync --extra langgraph --extra msaf
cp .env.example .env

uv run demo run happy                # clean run: classify -> enrich + fetch_refs -> decide -> handoff
uv run demo run transient-failure   # enrich fails twice; typed backoff retries succeed
uv run demo run crash-mid-effect    # worker dies between the side effect and the outcome write...
uv run demo worker --drain          # ...redelivery finishes the run without re-firing the effect
uv run demo run human-review        # decide comes back at 0.6 confidence; the run parks
uv run demo approve <review_token>  # wakes the parked run
uv run demo run compensation        # a node fails after handoff landed; handoff.compensate rolls it back
uv run demo replay <run_id> --from decide   # re-runs from `decide` with recorded inputs
uv run demo trace <run_id>          # trace tree: intent/outcome and attempt count per node
uv run demo inspect <run_id>        # raw state-store dump
```

Every command takes `--framework langgraph|msaf` (default `langgraph`). Same scenarios, same behaviour, different framework ergonomics - see [docs/LANGGRAPH_VS_MSAF.md](docs/LANGGRAPH_VS_MSAF.md).

To use real Azure OpenAI locally, fill in `AZURE_OPENAI_*` in `.env`.

## POC vs production, in one flag

Each framework variant exists twice, matching the post's two architectures:

| | `--variant poc` | `--variant prod` (default) |
| --- | --- | --- |
| Process model | one process owns everything | scheduler + stateless workers |
| State | in memory | durable store, intent written before every effect, outcome after |
| Tasks | in-process function calls | at-least-once queue with redelivery and DLQ |
| Crash mid-run | the run is gone (try it: `demo run crash-mid-effect --variant poc`) | redelivery resumes; recorded intent makes the retry idempotent |
| Human review | blocks the process | parks the run; an event wakes it |

The graph definition (`workflow.yaml`) is byte-identical across all four combinations. That's the post's central claim: when the runtime gets harder, the definition doesn't move.

## The prod-shaped local stack

The default local backends are SQLite (state) and a durable local queue - zero dependencies. To run against the same storage and queue semantics as the Azure deployment:

```bash
uv sync --extra langgraph --extra msaf --extra azure
docker compose up -d    # Postgres + Azure Service Bus emulator
DEMO_STATE_BACKEND=postgres DEMO_BROKER_BACKEND=servicebus \
SERVICEBUS_QUEUE=tasks-langgraph \
SERVICEBUS_CONNECTION_STRING="Endpoint=sb://localhost;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;" \
uv run demo run happy
```

Open `http://localhost:8080` for Adminer. Use server `postgres`, user `demo`, password `demo`, database `demo`.

## Deploy to Azure

```bash
azd up      # Container Apps (scheduler + workers, KEDA-scaled on queue depth),
            # Postgres Flexible Server, Service Bus + DLQ, Azure OpenAI,
            # Key Vault, Application Insights
azd down    # tear it all down
```

Walkthrough, cost notes, and teardown checks in [docs/AZURE_DEPLOY.md](docs/AZURE_DEPLOY.md). Traces export to Application Insights with span names equal to node ids, so the trace tree in the portal is the graph from `workflow.yaml`.

## ⚠️ Not production software

**There is no auth anywhere in this repo.** The CLI, the scheduler's `/review` endpoint, and the demo credentials are local-dev-only. It demonstrates runtime patterns, not a hardened service.

Deliberately out of scope:

- **A web UI animating the graph.** The CLI trace and App Insights cover it; a UI is its own product.
- **APIM in front of Azure OpenAI.** The next step for multi-tenant rate isolation - discussed in [docs/LANGGRAPH_VS_MSAF.md](docs/LANGGRAPH_VS_MSAF.md), not deployed, to keep cost and complexity sane.
- **Multi-region / HA Postgres.** A single Flexible Server with backups is enough to demonstrate durability.
- **An actual CRM.** The `handoff` effect writes to a local outbox table that exposes a queryable request id - the same shape as the post's idempotent-effect example, none of the third-party plumbing.

## Repo map

```
workflow.yaml          the case-triage graph - the one artefact shared by everything
src/common/            Node protocol, state store, broker, model gateway, executor,
                       scheduler, tracing, loader - the parts no framework provides
src/langgraph_app/     POC runner + worker on LangGraph
src/msaf_app/          the same, on Microsoft Agent Framework
src/cli/               the `demo` command
scenarios/             fault-injection definitions, one per scenario
infra/                 Bicep modules + azd wiring
docs/                  architecture, Azure walkthrough, framework comparison,
                       and the original spec this repo was built from
```

Start with [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) if you want the map
before the territory.

## License

[MIT](LICENSE)

