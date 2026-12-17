"""The example workflow in Temporal's time-skipping test server: days of waiting take milliseconds,
and the workflow runs as it would in production (replayed, deterministic, with retries)."""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator

import pytest
from temporalio import activity
from temporalio.client import Client, WorkflowFailureError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker
from valxel.audit import MemorySink

from workflow.activities import Steps
from workflow.model import Decision, Outcome, Request
from workflow.workflows import ApprovalWorkflow

QUEUE = "test"


@pytest.fixture(scope="module")
async def env() -> AsyncIterator[WorkflowEnvironment]:
    async with await WorkflowEnvironment.start_time_skipping() as e:
        yield e


async def start(client: Client, hours: float = 72.0):  # type: ignore[no-untyped-def]
    req = Request(id=f"r-{uuid.uuid4().hex[:8]}", tenant="t-1")
    return await client.start_workflow(ApprovalWorkflow.run, args=[req, hours], id=req.id, task_queue=QUEUE)


def audited(sink: MemorySink) -> list[str]:
    return [e["data"]["action"] for e in sink.events]


async def test_an_approved_request_is_applied(env: WorkflowEnvironment, steps: Steps, sink: MemorySink) -> None:
    async with Worker(env.client, task_queue=QUEUE, workflows=[ApprovalWorkflow], activities=steps.all()):
        handle = await start(env.client)
        await handle.signal(ApprovalWorkflow.decide, Decision(approved=True, by="u-7"))
        assert await handle.result() == Outcome("approved", "u-7")
        assert await handle.query(ApprovalWorkflow.status) == "approved"
    assert audited(sink) == ["request.submitted", "request.approved", "request.reserved", "request.applied"]


async def test_a_rejected_request_changes_nothing(env: WorkflowEnvironment, steps: Steps, sink: MemorySink) -> None:
    async with Worker(env.client, task_queue=QUEUE, workflows=[ApprovalWorkflow], activities=steps.all()):
        handle = await start(env.client)
        await handle.signal(ApprovalWorkflow.decide, Decision(approved=False, by="u-8"))
        await handle.signal(ApprovalWorkflow.decide, Decision(approved=True, by="u-9"))  # too late: the first counts
        assert await handle.result() == Outcome("rejected", "u-8")
    assert audited(sink) == ["request.submitted", "request.rejected"]


async def test_a_decision_without_a_person_is_ignored_and_the_request_expires(
    env: WorkflowEnvironment, steps: Steps, sink: MemorySink
) -> None:
    async with Worker(env.client, task_queue=QUEUE, workflows=[ApprovalWorkflow], activities=steps.all()):
        handle = await start(env.client, hours=48)
        await handle.signal(ApprovalWorkflow.decide, Decision(approved=True, by=""))
        assert await handle.result() == Outcome("expired")  # two days pass in the test server's time
    assert audited(sink) == ["request.submitted", "request.expired"]


async def test_a_failed_change_releases_what_was_reserved(
    env: WorkflowEnvironment, steps: Steps, sink: MemorySink
) -> None:
    @activity.defn(name="apply")
    async def apply_fails(req: Request) -> None:
        raise RuntimeError("the system of record is down")

    acts = [a for a in steps.all() if getattr(a, "__name__", "") != "apply"] + [apply_fails]
    async with Worker(env.client, task_queue=QUEUE, workflows=[ApprovalWorkflow], activities=acts):
        handle = await start(env.client)
        await handle.signal(ApprovalWorkflow.decide, Decision(approved=True, by="u-7"))
        with pytest.raises(WorkflowFailureError):
            await handle.result()
        assert await handle.query(ApprovalWorkflow.status) == "failed"
    assert audited(sink) == ["request.submitted", "request.approved", "request.reserved", "request.released"]
