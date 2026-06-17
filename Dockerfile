# One image for every deployable: scheduler, worker, and the one-shot CLI job.
# The container command picks the role (see infra/modules/containerapps.bicep).
FROM python:3.12-slim

COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /bin/

WORKDIR /app
COPY pyproject.toml uv.lock README.md LICENSE ./
COPY src ./src
RUN uv sync --frozen --no-dev --extra langgraph --extra msaf --extra azure

COPY workflow.yaml ./
COPY scenarios ./scenarios

ENV PATH="/app/.venv/bin:$PATH"
CMD ["demo", "worker"]
