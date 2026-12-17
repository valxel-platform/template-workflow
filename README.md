# template-workflow

A durable business process on [Temporal](https://temporal.io): steps that survive restarts and
deploys, timers that wait for days, compensation when a later step fails, and a person's decision
as a signal. The Valxel SDLC creates a product's workflow repos from this template (role `workflow`).

## The example

`ApprovalWorkflow` (src/workflow/workflows.py): a request someone must approve before it's applied.

1. `prepare`: record that the request is waiting.
2. Wait for the `decide` signal: a person's decision, sent by the product's API after it checked
   the person's token and that they may decide (never the person who made the request). Only the
   first decision counts. No decision within `WORKFLOW_DECISION_TIMEOUT_HOURS` (72): `expire`.
3. `record_decision`: on record as the person who decided.
4. Approved: `reserve`, then `apply`. If `apply` fails for good, `release` undoes `reserve`
   (compensation) and the workflow fails.

The `status` query says where a request is.

## How it runs

- **Worker** (`workflow-worker`): polls the product's Temporal namespace for its task queue and runs
  the workflows and activities. It serves nothing. It calls the plane's Temporal
  (`temporal-frontend.temporal.svc:7233`, platform-foundation docs/temporal.md) over the mesh's
  mTLS, in the product's own Temporal namespace, which it makes on first start.
- **Starting a workflow**: the product's API (a `provider`) starts it with the Temporal client and
  sends the signals. Workflow ids are the request's id, so a retry never starts a second one.
- **Determinism**: workflow code is replayed from its history; everything that touches the world
  is an activity, with a timeout and a retry policy. Change a running workflow with
  `workflow.patched()`.
- **History holds ids only**: what workflows and activities pass each other lands in Temporal's
  history for the namespace's retention. Pass ids; read records inside activities.

## Platform pieces

| What | Where |
| --- | --- |
| Audit records (ids only; required for payments and PHI) | `valxel.audit`, in each activity |
| Feature flags and their cohorts | `flags.py` (managed) |
| Product events | `valxel.events`, reported once a minute and at exit |
| Traces across the API, Temporal and activities | `TracingInterceptor`, `valxel.telemetry` |
| Error reports | `errors.py` (managed) |
| JSON logs | `logs.py` |

## Develop

```bash
uv sync
uv run pytest          # the workflows run in Temporal's time-skipping test server
uv run ruff check . && uv run ruff format --check . && uv run mypy
temporal server start-dev &                  # a local Temporal (the Temporal CLI)
uv run workflow-worker --once                # one example request, approved, to the end
```
