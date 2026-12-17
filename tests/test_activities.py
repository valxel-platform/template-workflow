"""The example's steps, each on its own (no Temporal server): what each audits, as whom."""

from temporalio.testing import ActivityEnvironment
from valxel import events
from valxel.audit import MemorySink

from workflow.activities import Steps
from workflow.model import Decision, Request

REQ = Request(id="r-1", tenant="t-1")


def actions(sink: MemorySink) -> list[tuple[str, str, str]]:
    return [(e["data"]["action"], e["data"]["actor"]["id"], e["data"]["actor"]["type"]) for e in sink.events]


async def test_each_step_is_audited_by_request_id_as_the_worker(steps: Steps, sink: MemorySink) -> None:
    env = ActivityEnvironment()
    for step in (steps.prepare, steps.reserve, steps.apply, steps.release, steps.expire):
        await env.run(step, REQ)
    assert actions(sink) == [
        ("request.submitted", "template-workflow", "service"),
        ("request.reserved", "template-workflow", "service"),
        ("request.applied", "template-workflow", "service"),
        ("request.released", "template-workflow", "service"),
        ("request.expired", "template-workflow", "service"),
    ]
    assert {tuple(e["data"]["resource"]["ids"]) for e in sink.events} == {("r-1",)}


async def test_a_decision_is_on_record_as_the_person_who_made_it(steps: Steps, sink: MemorySink) -> None:
    env = ActivityEnvironment()
    await env.run(steps.record_decision, REQ, Decision(approved=True, by="u-7"))
    await env.run(steps.record_decision, REQ, Decision(approved=False, by="u-8", reason="duplicate"))
    assert actions(sink) == [("request.approved", "u-7", "user"), ("request.rejected", "u-8", "user")]


async def test_applying_counts_a_product_event(steps: Steps) -> None:
    events.reset()
    await ActivityEnvironment().run(steps.apply, REQ)
    assert any("request_applied" in line for line in events.drain())


async def test_every_ending_counts_as_a_product_event(steps: Steps) -> None:
    """The approval and expiry rates come from request_decided (by outcome); undone applies from request_compensated."""
    events.reset()
    env = ActivityEnvironment()
    await env.run(steps.record_decision, REQ, Decision(approved=True, by="u-7"))
    await env.run(steps.record_decision, REQ, Decision(approved=False, by="u-8"))
    await env.run(steps.expire, REQ)
    await env.run(steps.release, REQ)
    assert events.drain() == ['valxel.events {"request_compensated":1,"request_decided":3}']
