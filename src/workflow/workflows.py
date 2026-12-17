"""The example workflow: a request waits for a person's decision, then is applied, undoing its first
step if the second fails. Replace it with the product's process; keep the shape.

Workflow code is replayed from its history, so it must be deterministic: no clock, randomness,
network, files or logging here (use workflow.now(), workflow.logger and activities). Every activity
has a timeout and a retry policy. Changing a running workflow's steps needs workflow.patched().
"""

from __future__ import annotations

from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError

with workflow.unsafe.imports_passed_through():
    from .activities import Steps
    from .model import Decision, Outcome, Request

TIMEOUT = timedelta(seconds=30)  # each step's own run; Temporal retries it by RETRY
RETRY = RetryPolicy(maximum_attempts=5, maximum_interval=timedelta(minutes=1))


@workflow.defn
class ApprovalWorkflow:
    def __init__(self) -> None:
        self._decision: Decision | None = None
        self._status = "submitted"

    @workflow.run
    async def run(self, req: Request, decision_timeout_hours: float = 72.0) -> Outcome:
        await workflow.execute_activity_method(Steps.prepare, req, start_to_close_timeout=TIMEOUT, retry_policy=RETRY)
        self._status = "waiting"
        try:
            await workflow.wait_condition(
                lambda: self._decision is not None, timeout=timedelta(hours=decision_timeout_hours)
            )
        except TimeoutError:
            self._status = "expired"
            await workflow.execute_activity_method(
                Steps.expire, req, start_to_close_timeout=TIMEOUT, retry_policy=RETRY
            )
            return Outcome("expired")

        decision = self._decision
        assert decision is not None  # wait_condition returned
        await workflow.execute_activity_method(
            Steps.record_decision, args=[req, decision], start_to_close_timeout=TIMEOUT, retry_policy=RETRY
        )
        if not decision.approved:
            self._status = "rejected"
            return Outcome("rejected", decision.by)

        self._status = "applying"
        await workflow.execute_activity_method(Steps.reserve, req, start_to_close_timeout=TIMEOUT, retry_policy=RETRY)
        try:
            await workflow.execute_activity_method(Steps.apply, req, start_to_close_timeout=TIMEOUT, retry_policy=RETRY)
        except ActivityError:
            self._status = "failed"
            await workflow.execute_activity_method(
                Steps.release, req, start_to_close_timeout=TIMEOUT, retry_policy=RETRY
            )  # compensation
            raise
        self._status = "approved"
        return Outcome("approved", decision.by)

    @workflow.signal
    def decide(self, decision: Decision) -> None:
        """A person's decision; only the first counts."""
        if self._decision is None and decision.by:
            self._decision = decision

    @workflow.query
    def status(self) -> str:
        return self._status
