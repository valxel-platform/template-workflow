# Working on this repo

Built from the Valxel template for a durable business process on Temporal. README.md explains the
design; this file is what to know before changing it.

## Commands

```bash
uv sync
uv run pytest            # workflows in Temporal's time-skipping test server; activities on their own
uv run ruff check . && uv run ruff format --check . && uv run mypy
```

Run all of them before you call a change done.

## Where a change goes

| To change | Edit |
| --- | --- |
| The process: its steps, waits, decisions and compensation | `src/workflow/workflows.py` |
| What each step does to the world | `src/workflow/activities.py` (register new ones in `Steps.all`) |
| What steps and signals carry | `src/workflow/model.py` (ids and decisions, never records) |
| Connecting to Temporal, the task queue | `src/workflow/worker.py`, `settings.py` (prefix `WORKFLOW_`) |
| What the image is checked against | `conformance.yaml` |

## Conventions

- Workflow code is deterministic: no clock, randomness, network, files or logging in
  `workflows.py` (`workflow.now()`, `workflow.logger`, activities instead).
- Every activity has a timeout and a retry policy, and is safe to run twice.
- A step that changes something gets its compensation, run when a later step fails.
- A person's decision arrives as a signal carrying who decided; the activity that acts on it
  audits it as that person. The product's API checks the person may decide before signalling.
- Changing a workflow that has running instances: `workflow.patched()`, never edit steps in place.
- New behavior goes behind the feature's flag: `flags.enabled("<key>", user=...)`.
- Record what the feature's goal counts with `events.record("<event>")` (from `valxel`): categories only.
- Audit records (`valxel.audit`) carry ids only; no PHI, tokens or record content in history, logs,
  spans, events or error reports.

## Don't edit

- `src/workflow/flags.py` and `src/workflow/errors.py`: the platform keeps them exact. Change them in
  valxel-platform/agentic-sdlc.
- The `valxel` library (audit, events, cohorts, telemetry): a dependency, pinned to one version per
  product in `pyproject.toml`. Change it in valxel-platform/valxel-py.
- `.github/workflows/security.yml`, `.github/scripts/`, `contracts/audit/`, `contracts/events/`:
  managed by the platform.
