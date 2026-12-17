import pytest
from valxel.audit import Auditor, MemorySink

from workflow.activities import Steps


@pytest.fixture
def sink() -> MemorySink:
    return MemorySink()


@pytest.fixture
def steps(sink: MemorySink) -> Steps:
    return Steps(Auditor(sink, service="template-workflow", product="acme", environment="test", required=False))
