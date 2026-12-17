"""Error reports (errors.py, managed) and JSON logs, as this worker sends them."""

import json
import logging

from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from valxel import telemetry

from workflow import errors
from workflow.logs import JsonFormatter

telemetry.setup("template-workflow", exporter=InMemorySpanExporter())


def test_error_reports_carry_the_component_and_trace_and_nothing_personal():
    with telemetry.tracer("workflow").start_as_current_span("x"):
        event = errors.scrub(
            {
                "user": {"id": "nurse-7"},
                "extra": {"a": 1},
                "breadcrumbs": [1],
                "request": {"url": "/x?ssn=1"},
                "exception": {
                    "values": [{"value": "patient 123 not found", "stacktrace": {"frames": [{"vars": {"x": 1}}]}}]
                },
                "logentry": {"message": "sent %s", "params": ["Jane"], "formatted": "sent Jane"},
                "message": "sent Jane",
            }
        )
    assert not {"user", "extra", "breadcrumbs", "message"} & set(event)
    assert event.get("request", {}) == {"url": "/x"}  # the path only: never a query string
    assert (
        "value" not in event["exception"]["values"][0]
        and "vars" not in event["exception"]["values"][0]["stacktrace"]["frames"][0]
    )
    assert event["logentry"] == {"message": "sent %s"} and len(event["tags"]["trace_id"]) == 32
    assert errors.start_errors({}) is False


def test_sentry_starts_with_a_dsn_and_tags_the_component():
    import sentry_sdk

    assert errors.start_errors({"SENTRY_DSN": "https://k@sentry.example.com/1", "WORKFLOW_ENVIRONMENT": "staging"})
    assert sentry_sdk.get_isolation_scope()._tags["component"] == "template-workflow"
    errors.flush()
    sentry_sdk.init()  # off again
    telemetry.shutdown()


def test_log_lines_are_json_with_the_trace_and_the_exception():
    formatter = JsonFormatter("template-workflow")
    record = logging.LogRecord("workflow", logging.ERROR, __file__, 1, "step failed", None, None)
    record.fields = {"workflow.outcome": "failed"}
    try:
        raise ValueError("boom")
    except ValueError:
        import sys

        record.exc_info = sys.exc_info()
    with telemetry.tracer("workflow").start_as_current_span("x"):
        line = json.loads(formatter.format(record))
    assert line["message"] == "step failed" and line["workflow.outcome"] == "failed"
    assert line["error.type"] == "ValueError" and len(line["trace.id"]) == 32
