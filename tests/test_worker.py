"""The worker's wiring: its Temporal namespace, the audit trail, and one example request end to end."""

from __future__ import annotations

import pytest
from temporalio.client import Client
from temporalio.service import RPCError, RPCStatusCode
from temporalio.testing import WorkflowEnvironment

from workflow import worker as w
from workflow.settings import Settings


def test_the_namespace_is_the_products_unless_named() -> None:
    assert w.namespace(Settings(product="emr")) == "emr"
    assert w.namespace(Settings(product="emr", temporal_namespace="emr-approvals")) == "emr-approvals"
    assert w.namespace(Settings()) == "default"


class _Service:
    def __init__(self, error: Exception | None = None) -> None:
        self.error = error
        self.requests: list = []

    async def register_namespace(self, req):
        self.requests.append(req)
        if self.error:
            raise self.error


class _Client:
    def __init__(self, service: _Service) -> None:
        self.workflow_service = service


async def test_the_namespace_is_made_once_with_its_retention() -> None:
    made = _Service()
    await w.ensure_namespace(_Client(made), Settings(product="emr"))  # type: ignore[arg-type]
    assert made.requests[0].namespace == "emr"
    assert made.requests[0].workflow_execution_retention_period.seconds == 30 * 86400
    there = _Service(RPCError("exists", RPCStatusCode.ALREADY_EXISTS, b""))
    await w.ensure_namespace(_Client(there), Settings(product="emr"))  # type: ignore[arg-type]
    down = _Service(RPCError("unavailable", RPCStatusCode.UNAVAILABLE, b""))
    with pytest.raises(RPCError):
        await w.ensure_namespace(_Client(down), Settings(product="emr"))  # type: ignore[arg-type]


def test_the_audit_trail_is_required_for_payments_and_phi() -> None:
    assert w.auditor(Settings(data_class="phi")).required is True
    assert w.auditor(Settings(data_class="general")).required is False
    assert w.auditor(Settings(data_class="general", audit_required=True)).required is True


async def test_once_runs_one_request_to_the_end(monkeypatch: pytest.MonkeyPatch) -> None:
    async with await WorkflowEnvironment.start_time_skipping() as env:

        async def connect(settings: Settings) -> Client:
            return env.client

        monkeypatch.setattr(w, "connect", connect)
        assert await w.serve(Settings(task_queue="once"), once=True) == 0


def test_main_runs_once_and_exits(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: dict[str, bool] = {}

    async def serve(settings: Settings, once: bool) -> int:
        seen["once"] = once
        return 0

    monkeypatch.setattr(w, "serve", serve)
    assert w.main(["--once"]) == 0 and seen == {"once": True}
