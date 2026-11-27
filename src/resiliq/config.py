"""Runtime configuration, read from RESILIQ_* environment variables (or a .env file)."""

from __future__ import annotations

from pydantic import model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="RESILIQ_", env_file=".env", extra="ignore")

    database_url: str = "postgresql+asyncpg://resiliq:resiliq@localhost:5432/resiliq"
    redis_url: str = "redis://localhost:6379/0"
    queue_prefix: str = "resiliq"

    # Retries
    default_max_attempts: int = 5
    backoff_base_seconds: float = 1.0
    backoff_cap_seconds: float = 300.0

    # Execution
    job_timeout_seconds: float = 30.0
    lease_seconds: float = 60.0
    worker_concurrency: int = 8
    reserve_timeout_seconds: float = 1.0
    shutdown_grace_seconds: float = 30.0

    # Liveness and recovery
    heartbeat_interval_seconds: float = 5.0
    heartbeat_ttl_seconds: float = 15.0
    maintenance_interval_seconds: float = 2.0
    stale_queued_seconds: float = 30.0

    # Circuit breaker (per job type)
    breaker_failure_threshold: int = 5
    breaker_reset_seconds: float = 30.0

    # Ops
    worker_metrics_port: int = 9100
    api_host: str = "0.0.0.0"
    api_port: int = 8000
    log_level: str = "INFO"

    @model_validator(mode="after")
    def _check_invariants(self) -> Settings:
        if self.lease_seconds <= self.job_timeout_seconds:
            raise ValueError("lease_seconds must be greater than job_timeout_seconds, "
                             "otherwise a healthy job could lose its lease while still running")
        if self.heartbeat_ttl_seconds <= self.heartbeat_interval_seconds:
            raise ValueError("heartbeat_ttl_seconds must be greater than heartbeat_interval_seconds")
        if self.default_max_attempts < 1:
            raise ValueError("default_max_attempts must be >= 1")
        return self
