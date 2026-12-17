"""The worker: polls the product's Temporal for this component's task queue and runs its workflows
and activities. It calls the plane's Temporal over the mesh's mTLS, in the product's own Temporal
namespace (made on first start); it serves nothing.

    workflow-worker            run until the platform stops the pod
    workflow-worker --once     conformance and local checks: run one example request to the end
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import logging
import signal
import uuid
from typing import Any

from google.protobuf.duration_pb2 import Duration
from temporalio.api.workflowservice.v1 import RegisterNamespaceRequest
from temporalio.client import Client
from temporalio.contrib.opentelemetry import TracingInterceptor
from temporalio.service import RPCError, RPCStatusCode
from temporalio.worker import Worker
from valxel import cohorts, events, telemetry
from valxel.audit import Auditor, make_sink

from . import errors, flags, logs
from .activities import Steps
from .component import COMPONENT
from .model import Decision, Outcome, Request
from .settings import Settings
from .workflows import ApprovalWorkflow

log = logging.getLogger(__name__)


def auditor(settings: Settings) -> Auditor:
    """The audit trail: required (a step that can't publish its record fails, and Temporal retries
    it) for payments and PHI."""
    required = settings.audit_required
    if required is None:
        required = settings.data_class in ("payments", "phi")
    sink = make_sink(
        settings.audit_sink,
        bootstrap=settings.audit_kafka_bootstrap,
        topic=settings.audit_topic,
        config=dict(settings.audit_kafka_config),
        data_class=settings.data_class,
    )
    return Auditor(
        sink,
        service=COMPONENT,
        product=settings.product,
        environment=settings.environment,
        data_class=settings.data_class,
        required=required,
    )


def namespace(settings: Settings) -> str:
    return settings.temporal_namespace or settings.product or "default"


async def ensure_namespace(client: Client, settings: Settings) -> None:
    """The product's Temporal namespace, made if it isn't there. Temporal serves a new one within
    seconds; until then the worker's polls fail and retry on their own."""
    req = RegisterNamespaceRequest(
        namespace=namespace(settings),
        workflow_execution_retention_period=Duration(seconds=settings.temporal_retention_days * 86400),
    )
    try:
        await client.workflow_service.register_namespace(req)
        log.info("made the Temporal namespace", extra={"fields": {"temporal.namespace": req.namespace}})
    except RPCError as e:
        if e.status != RPCStatusCode.ALREADY_EXISTS:
            raise


async def connect(settings: Settings) -> Client:
    client = await Client.connect(
        settings.temporal_address, namespace=namespace(settings), interceptors=[TracingInterceptor()]
    )
    await ensure_namespace(client, settings)
    return client


def worker(client: Client, settings: Settings, steps: Steps) -> Worker:
    return Worker(client, task_queue=settings.task_queue, workflows=[ApprovalWorkflow], activities=steps.all())


async def run_once(client: Client, settings: Settings) -> Outcome:
    """One example request, approved, to the end: what conformance checks the image does."""
    req = Request(id=f"check-{uuid.uuid4().hex[:8]}", tenant="conformance")
    handle = await client.start_workflow(
        ApprovalWorkflow.run, args=[req, settings.decision_timeout_hours], id=req.id, task_queue=settings.task_queue
    )
    await handle.signal(ApprovalWorkflow.decide, Decision(approved=True, by="conformance-check"))
    return await handle.result()


async def serve(settings: Settings, once: bool) -> int:
    client = await connect(settings)
    steps = Steps(auditor(settings))
    async with worker(client, settings, steps):
        if once:
            outcome = await run_once(client, settings)
            log.info("one request ran to the end", extra={"fields": {"workflow.outcome": outcome.status}})
            return 0 if outcome.status == "approved" else 1
        await until_stopped()  # leaving the block lets running activities finish (graceful shutdown)
    return 0


async def until_stopped() -> None:  # pragma: no cover - runs until the platform stops the pod
    """Report product events and flag cohorts once a minute, until SIGTERM or SIGINT."""
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        with contextlib.suppress(NotImplementedError):  # not on every platform
            loop.add_signal_handler(sig, stop.set)
    reporting = asyncio.create_task(report_every(60.0))
    await stop.wait()
    reporting.cancel()


async def report_every(period_s: float) -> None:  # pragma: no cover - runs until the worker stops
    """The product events and flag cohorts the worker counted, once a minute, as log lines."""
    while True:
        await asyncio.sleep(period_s)
        events.report()
        cohorts.report()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="workflow-worker")
    parser.add_argument("--once", action="store_true", help="run one example request to the end, then exit")
    args: Any = parser.parse_args(argv)
    settings = Settings()
    logs.setup(COMPONENT, settings.log_level)
    telemetry.setup(COMPONENT)
    errors.start_errors()
    flags.configure(settings)
    cohorts.configure(slow_ms=settings.cohorts_slow_ms)
    try:
        return asyncio.run(serve(settings, args.once))
    finally:
        events.report()
        cohorts.report()
        telemetry.shutdown()
        errors.flush()


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
