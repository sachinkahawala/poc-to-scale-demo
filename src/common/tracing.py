"""Tracing with one rule: span names are node ids.

The workflow definition is the schema for the trace - the span tree in
Application Insights (or `demo trace` locally) has the same shape as
workflow.yaml. Structured stdout logging lives here too, so every component
narrates what the runtime did in a form a reader can scan.
"""

from __future__ import annotations

import os
from datetime import datetime

from opentelemetry import trace
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from rich.console import Console

_console = Console(highlight=False)
_configured = False

_EVENT_STYLES = {
    "intent": "yellow",
    "outcome": "green",
    "short-circuit": "bold green",
    "recovered": "bold green",
    "retry": "magenta",
    "error": "red",
    "crash": "bold red",
    "parked": "cyan",
    "wake": "cyan",
    "compensate": "bold magenta",
    "run": "bold",
    "llm": "blue",
}


def setup_tracing(service_name: str) -> trace.Tracer:
    """Idempotent. Exports to Application Insights when configured; the local
    trace view is rendered from the state store by `demo trace`, not from OTel."""
    global _configured
    if not _configured:
        provider = TracerProvider(resource=Resource.create({"service.name": service_name}))
        conn = os.environ.get("APPLICATIONINSIGHTS_CONNECTION_STRING", "").strip()
        if conn:
            try:
                # azure-monitor-opentelemetry-exporter 1.0.0b45 imports
                # LogData from the SDK package root. Newer OpenTelemetry SDKs
                # renamed that public export, but the Azure trace exporter only
                # needs the log class for package import side effects.
                import opentelemetry.sdk._logs as sdk_logs

                if not hasattr(sdk_logs, "LogData") and hasattr(sdk_logs, "ReadableLogRecord"):
                    vars(sdk_logs)["LogData"] = vars(sdk_logs)["ReadableLogRecord"]

                from azure.monitor.opentelemetry.exporter import AzureMonitorTraceExporter

                provider.add_span_processor(
                    BatchSpanProcessor(AzureMonitorTraceExporter(connection_string=conn))
                )
            except Exception as exc:  # telemetry should never stop workflow execution
                _console.print(
                    "[yellow]Application Insights exporter disabled:[/yellow] "
                    f"{exc.__class__.__name__}: {exc}"
                )
        trace.set_tracer_provider(provider)
        _configured = True
    return trace.get_tracer(service_name)


def log(event: str, **fields: object) -> None:
    """One structured line per runtime event: timestamp, event, key=value..."""
    style = _EVENT_STYLES.get(event, "white")
    ts = datetime.now().strftime("%H:%M:%S.%f")[:-3]
    kv = "  ".join(f"[dim]{k}=[/dim]{v}" for k, v in fields.items())
    _console.print(f"[dim]{ts}[/dim]  [{style}]{event:<14}[/{style}] {kv}")
