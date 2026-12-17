"""Settings, from the environment (prefix WORKFLOW_)."""

from __future__ import annotations

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="WORKFLOW_")

    # dev | staging | production. OpenChoreo sets it.
    environment: str = "dev"
    log_level: str = "INFO"
    # The product's Temporal: its frontend and namespace. The worker polls one task queue there.
    temporal_address: str = "localhost:7233"
    temporal_namespace: str = "default"
    task_queue: str = "template-workflow"
    # mTLS to Temporal in deployed environments: the platform mounts this workload's certificate
    # (files, never environment variables). Unset: plaintext, for local development only.
    temporal_tls_cert_file: str = ""
    temporal_tls_key_file: str = ""
    temporal_tls_ca_file: str = ""
    # How long the example waits for a person's decision before it expires the request.
    decision_timeout_hours: float = 72.0
    # The product's data class (general | payments | phi): audit records must reach Kafka over TLS,
    # and a step whose record can't be published fails, for payments and PHI.
    data_class: str = "general"
    product: str = ""  # the product's id, e.g. emr: in audit records
    # Audit trail (valxel.audit): "kafka" in deployed environments, "log" locally.
    audit_sink: str = "log"
    audit_kafka_bootstrap: str = ""
    audit_topic: str = "audit.v1"
    audit_kafka_config: dict[str, str] = {}  # extra librdkafka settings: security.protocol, sasl.*
    audit_required: bool | None = None  # default: required for payments and PHI
    # Feature flags (flags.py): the product's Flipt over OFREP. Unset: every flag reads its default.
    flags_url: str = ""
    flags_environment: str = ""  # Flipt environment, e.g. production (header x-flipt-environment)
    flags_namespace: str = ""  # the product's Flipt namespace, e.g. emr
    flags_token: str = ""
    flags_timeout_s: float = 0.25
    flags_cache_s: float = 30.0
    cohorts_slow_ms: float = 60000.0  # a step slower than this counts as slow in its flag cohort
