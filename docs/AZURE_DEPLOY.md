# Deploying to Azure

One `azd up` provisions and deploys everything. Expect ~10-15 minutes the
first time.

## Prerequisites

- [Azure Developer CLI](https://learn.microsoft.com/azure/developer/azure-developer-cli/install-azd) (`azd`)
- An Azure subscription with quota for Azure OpenAI (`gpt-4.1-mini`
  GlobalStandard, 10K TPM by default). The Bicep defaults the Azure OpenAI
  resource to `eastus2`; the rest of the stack can still be deployed to your
  chosen app location.
- Docker (azd builds the image locally)

## Up

```bash
azd auth login
azd up
```

You'll be prompted for an environment name, a location, and a Postgres
password (`POSTGRES_PASSWORD` - it goes to Key Vault, nowhere else).
Choose the app location for `location` (for example `australiaeast`); Azure
OpenAI is controlled separately by `openAiLocation` and defaults to `eastus2`.

What gets created (all named with a hash of your environment name):

| Resource | Purpose | Cost driver |
| --- | --- | --- |
| Container Apps environment | scheduler + workers + CLI job | consumption: ~$0 idle |
| `scheduler-{langgraph,msaf}` | 1 replica each, internal ingress | the always-on part: ~2 × $4/mo |
| `worker-{langgraph,msaf}` | KEDA-scaled 0→5 on queue depth | $0 when the queue is empty |
| `cli` Container App Job | one-shot `demo` commands in-environment | per-second, negligible |
| Postgres Flexible Server B1ms | durable state | ~$15/mo - **the main standing cost** |
| Service Bus Standard | `tasks-langgraph`, `tasks-msaf` + DLQs | ~$10/mo base |
| Azure OpenAI | one `gpt-4.1-mini` deployment in `openAiLocation` | per token; the budget cap in the gateway limits per-run spend |
| Key Vault, ACR Basic, Log Analytics, App Insights | secrets, images, traces | a few $/mo |

**This stack costs real money while it exists (~$30-35/mo standing, before
tokens). Run `azd down` when you're done.**

## Running the scenarios against Azure

The CLI job runs the same `demo` commands inside the environment, against the
real Postgres + Service Bus + Azure OpenAI:

```bash
RG=$(azd env get-value AZURE_RESOURCE_GROUP)
JOB=$(az containerapp job list -g "$RG" \
  --query "[?tags.\"azd-service-name\"=='cli'].name | [0]" -o tsv)
LG_SCHED=$(az containerapp list -g "$RG" \
  --query "[?tags.\"azd-service-name\"=='scheduler-langgraph'].name | [0]" -o tsv)
MSAF_SCHED=$(az containerapp list -g "$RG" \
  --query "[?tags.\"azd-service-name\"=='scheduler-msaf'].name | [0]" -o tsv)

# one-shot happy path inside Azure, using the same command you run locally
az containerapp job update -g "$RG" -n "$JOB" --container-name cli \
  --set-env-vars DEMO_FRAMEWORK=langgraph SERVICEBUS_QUEUE=tasks-langgraph \
    SCHEDULER_URL=http://$LG_SCHED \
  --command demo \
  --args run happy
az containerapp job start -g "$RG" -n "$JOB"

# read the run output
az containerapp job logs show -g "$RG" -n "$JOB" --container cli \
  --tail 120 --format text
```

For the MSAF stack, switch the framework, queue, and scheduler URL:

```bash
az containerapp job update -g "$RG" -n "$JOB" --container-name cli \
  --set-env-vars DEMO_FRAMEWORK=msaf SERVICEBUS_QUEUE=tasks-msaf \
    SCHEDULER_URL=http://$MSAF_SCHED \
  --command demo \
  --args run happy
az containerapp job start -g "$RG" -n "$JOB"
az containerapp job logs show -g "$RG" -n "$JOB" --container cli \
  --tail 120 --format text
```

To test the deployed scheduler + KEDA-scaled worker path, submit through the
scheduler's internal ingress. The CLI job can reach it because it runs inside
the same Container Apps environment:

```bash
az containerapp job update -g "$RG" -n "$JOB" --container-name cli \
  --set-env-vars DEMO_FRAMEWORK=langgraph SERVICEBUS_QUEUE=tasks-langgraph \
    SCHEDULER_URL=http://$LG_SCHED \
  --command demo \
  --args submit happy
az containerapp job start -g "$RG" -n "$JOB"
az containerapp job logs show -g "$RG" -n "$JOB" --container cli \
  --tail 50 --format text
```

After the worker has had a few seconds to drain the queue, inspect the run:

```bash
RUN_ID=run-... # from the previous logs
az containerapp job update -g "$RG" -n "$JOB" --container-name cli \
  --command demo \
  --args trace "$RUN_ID"
az containerapp job start -g "$RG" -n "$JOB"
az containerapp job logs show -g "$RG" -n "$JOB" --container cli \
  --tail 120 --format text
```

Avoid passing app flags such as `--framework` through `az containerapp job
update`; the Container Apps extension may parse them as Azure CLI flags. Use
`DEMO_FRAMEWORK` for Azure job invocations.

The crash and review scenarios work the same way they do locally - the
difference is that redelivery is now real Service Bus lock expiry, the state
is a real Postgres, and KEDA cold-starts a worker when the queue goes
non-empty. The flow for a parked review:

```bash
az containerapp job update -g "$RG" -n "$JOB" --container-name cli \
  --set-env-vars DEMO_FRAMEWORK=langgraph SERVICEBUS_QUEUE=tasks-langgraph \
    SCHEDULER_URL=http://$LG_SCHED \
  --command demo \
  --args run human-review
az containerapp job start -g "$RG" -n "$JOB"
# ...find the token in the execution logs, then:
TOKEN=review-...
az containerapp job update -g "$RG" -n "$JOB" --container-name cli \
  --command demo \
  --args approve "$TOKEN"
az containerapp job start -g "$RG" -n "$JOB"
```

(`demo approve` posts to the scheduler's internal ingress; the job runs inside
the environment, so it can reach it. Nothing is exposed publicly - and
remember, there is **no auth** on any of this.)

## Traces

Open Application Insights (`appi-...`) → Transaction search. Span names are
node ids; the end-to-end transaction view shows the same tree
`demo trace` prints locally, because the workflow definition is the schema
for the trace.

## What this deliberately doesn't do

- **Private networking for Postgres.** Public access with the
  allow-Azure-services firewall rule keeps the demo simple. The upgrade path:
  VNet-integrate the Container Apps environment, give Postgres a private
  endpoint + private DNS zone, drop the firewall rule.
- **APIM in front of Azure OpenAI.** See
  [LANGGRAPH_VS_MSAF.md](LANGGRAPH_VS_MSAF.md#whats-next-on-azure).
- **HA Postgres / multi-region.** A single Flexible Server with 7-day backups
  is enough to demonstrate durability.

## Down

```bash
azd down --purge
```

`--purge` also purges the soft-deleted Key Vault and Azure OpenAI account so
nothing lingers. Verify with:

```bash
az group exists --name rg-<your-env-name>   # should print false
```
