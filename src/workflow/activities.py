"""The example's steps. Everything that touches the world happens here, never in a workflow: an
activity may call other components, read the clock or fail, and Temporal retries it by its policy.
Each step that changes something is audited (ids only) and is safe to run twice, since a retry after
a timeout may repeat a step that had in fact finished.

Replace the bodies with the product's steps; keep the audit records and the compensation pairs
(reserve and release): a step whose effect must be undone when a later one fails gets its undo.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import Any

from temporalio import activity
from valxel import events
from valxel.audit import Actor, Auditor

from . import flags
from .component import COMPONENT
from .model import Decision, Request

log = logging.getLogger(__name__)

EXAMPLE_FLAG = "template.workflow.example"  # the example's feature flag


class Steps:
    """The activities, bound to this worker's audit trail."""

    def __init__(self, auditor: Auditor) -> None:
        self.auditor = auditor
        self.actor = Actor(id=COMPONENT, type="service")

    def all(self) -> list[Callable[..., Any]]:
        return [self.prepare, self.record_decision, self.reserve, self.apply, self.release, self.expire]

    @activity.defn
    async def prepare(self, req: Request) -> None:
        """Check the request can go ahead (here: nothing to check) and record that it's waiting."""
        self.auditor.record("request.submitted", actor=self.actor, resource=("request", [req.id]))

    @activity.defn
    async def record_decision(self, req: Request, decision: Decision) -> None:
        """The person's decision, on record as theirs."""
        outcome = "approved" if decision.approved else "rejected"
        self.auditor.record(
            f"request.{outcome}", actor=Actor(id=decision.by, type="user"), resource=("request", [req.id])
        )
        events.record("request_decided", outcome=outcome)

    @activity.defn
    async def reserve(self, req: Request) -> None:
        """The first change: e.g. hold a slot or an amount. Its undo is `release`."""
        self.auditor.record("request.reserved", actor=self.actor, resource=("request", [req.id]))

    @activity.defn
    async def apply(self, req: Request) -> None:
        """The change itself. If it fails for good, the workflow releases what `reserve` held."""
        with_new = flags.enabled(EXAMPLE_FLAG, user=req.tenant)
        self.auditor.record("request.applied", actor=self.actor, resource=("request", [req.id]))
        events.record("request_applied", path="new" if with_new else "current")

    @activity.defn
    async def release(self, req: Request) -> None:
        """Compensation: undo `reserve`. Safe to run when nothing was reserved."""
        self.auditor.record("request.released", actor=self.actor, resource=("request", [req.id]))
        events.record("request_compensated")

    @activity.defn
    async def expire(self, req: Request) -> None:
        """Nobody decided in time."""
        self.auditor.record("request.expired", actor=self.actor, resource=("request", [req.id]))
        events.record("request_decided", outcome="expired")
