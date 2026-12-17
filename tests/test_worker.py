"""The worker's wiring: Temporal TLS, the audit trail, and one example request end to end."""

from __future__ import annotations

from pathlib import Path

import pytest
from temporalio.client import Client, TLSConfig
from temporalio.testing import WorkflowEnvironment

from workflow import worker as w
from workflow.settings import Settings


def test_deployed_environments_need_mtls(tmp_path: Path) -> None:
    assert w.tls(Settings(environment="dev")) is False
    with pytest.raises(RuntimeError, match="TLS_CERT_FILE"):
        w.tls(Settings(environment="production"))
    for name in ("cert", "key", "ca"):
        (tmp_path / name).write_bytes(name.encode())
    cfg = w.tls(
        Settings(
            environment="production",
            temporal_tls_cert_file=str(tmp_path / "cert"),
            temporal_tls_key_file=str(tmp_path / "key"),
            temporal_tls_ca_file=str(tmp_path / "ca"),
        )
    )
    assert isinstance(cfg, TLSConfig) and cfg.client_cert == b"cert" and cfg.server_root_ca_cert == b"ca"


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
