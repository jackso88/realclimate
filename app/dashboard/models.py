"""Validated settings and response models of the dashboard service."""

from pathlib import Path
from typing import ClassVar, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    PositiveInt,
    field_validator,
    model_validator,
)

ServiceState = Literal["ok", "stuck", "down", "unknown"]


class DashboardSettings(BaseModel):
    """Environment settings of the dashboard.

    The heartbeat thresholds use the same variables as the health monitor, so
    the dashboard and the Telegram alerts always agree on what "down" and
    "stuck" mean.

    Args:
        bootstrap_servers: Comma-separated Kafka broker addresses.
        host: Address the HTTP server listens on.
        port: Port the HTTP server listens on.
        excluded_csv_path: Manual-review CSV written by the core worker.
        monitored_services: Heartbeat names shown on the monitoring page.
        heartbeat_timeout_seconds: Heartbeat age after which a service is down.
        max_busy_seconds: Busy time after which a live service is stuck.
        busy_limit_overrides: Per-service replacements for ``max_busy_seconds``.
        lag_groups: Consumer groups whose lag is reported.
        lag_cache_seconds: How long one lag reading is reused.
        db_timeout_seconds: Longest wait for the database service's answer.
        reports_dir: Folder where PDF reports are kept; they are never deleted
            automatically.
        chromium_binary: Chromium executable used to print reports.
        pdf_timeout_seconds: Longest time one PDF may take to render.
    """

    model_config = ConfigDict(
        extra="ignore", str_strip_whitespace=True, populate_by_name=True
    )

    DEFAULT_MONITORED_SERVICES: ClassVar[tuple[str, ...]] = (
        "core",
        "uploader",
        "scheduler",
        "admin_auth",
        "rate_limiter",
        "notifications_bot",
        "notifications_email",
        "downloader_current",
        "downloader_reference",
        "db_service",
        "analytics",
    )
    DEFAULT_LAG_GROUPS: ClassVar[tuple[str, ...]] = (
        "core-service",
        "uploader-service",
        "current-downloader-service",
        "reference-downloader-service",
        "admin-auth-service",
        "rate-limiter-service",
        "db-service",
        "analytics-service",
        "telegram-notifications",
        "email-notifications",
    )

    bootstrap_servers: str = Field(
        default="localhost:9092",
        validation_alias="KAFKA_BOOTSTRAP_SERVERS",
        min_length=1,
    )
    host: str = Field(default="0.0.0.0", validation_alias="DASHBOARD_HOST")
    port: int = Field(default=8090, validation_alias="DASHBOARD_PORT", ge=1, le=65535)
    excluded_csv_path: Path = Field(
        default=Path("/app/storage/outputs/for_zalivka_excluded.csv"),
        validation_alias="EXCLUDED_CSV_PATH",
    )
    monitored_services: tuple[str, ...] = Field(
        default=DEFAULT_MONITORED_SERVICES,
        validation_alias="HEALTH_MONITORED_SERVICES",
        min_length=1,
    )
    heartbeat_timeout_seconds: PositiveInt = Field(
        default=120, validation_alias="HEALTH_HEARTBEAT_TIMEOUT_SECONDS"
    )
    max_busy_seconds: PositiveInt = Field(
        default=5400, validation_alias="HEALTH_MAX_BUSY_SECONDS"
    )
    busy_limit_overrides: dict[str, PositiveInt] = Field(
        default_factory=dict, validation_alias="HEALTH_MAX_BUSY_OVERRIDES"
    )
    lag_groups: tuple[str, ...] = Field(
        default=DEFAULT_LAG_GROUPS, validation_alias="DASHBOARD_LAG_GROUPS"
    )
    lag_cache_seconds: PositiveInt = Field(
        default=15, validation_alias="DASHBOARD_LAG_CACHE_SECONDS"
    )
    db_timeout_seconds: PositiveInt = Field(
        default=30, validation_alias="DASHBOARD_DB_TIMEOUT_SECONDS"
    )
    reports_dir: Path = Field(
        default=Path("/app/storage/reports"), validation_alias="REPORTS_DIR"
    )
    chromium_binary: str = Field(
        default="chromium", validation_alias="CHROMIUM_BINARY", min_length=1
    )
    pdf_timeout_seconds: PositiveInt = Field(
        default=60, validation_alias="DASHBOARD_PDF_TIMEOUT_SECONDS"
    )

    @field_validator("monitored_services", "lag_groups", mode="before")
    @classmethod
    def parse_names(cls, value: object) -> tuple[str, ...]:
        """Turn a comma-separated list into distinct, non-empty names."""
        if isinstance(value, str):
            value = value.split(",")
        if not isinstance(value, (tuple, list)):
            raise ValueError("must be a comma-separated list of names")
        names = tuple(dict.fromkeys(item.strip() for item in value if item.strip()))
        if not names:
            raise ValueError("must name at least one entry")
        return names

    @field_validator("busy_limit_overrides", mode="before")
    @classmethod
    def parse_busy_overrides(cls, value: object) -> dict[str, int]:
        """Parse comma-separated ``service=seconds`` overrides."""
        if value is None or value == "":
            return {}
        if isinstance(value, dict):
            return value
        if not isinstance(value, str):
            raise ValueError("must be service=seconds pairs")
        overrides: dict[str, int] = {}
        for entry in (part.strip() for part in value.split(",") if part.strip()):
            name, separator, seconds = entry.partition("=")
            try:
                limit = int(seconds)
            except ValueError:
                limit = 0
            if not separator or not name.strip() or limit <= 0:
                raise ValueError(
                    f"entries must look like service=seconds, got {entry!r}"
                )
            overrides[name.strip()] = limit
        return overrides

    @model_validator(mode="after")
    def overrides_are_monitored(self) -> "DashboardSettings":
        """Reject override names that are not monitored services."""
        for name in self.busy_limit_overrides:
            if name not in self.monitored_services:
                raise ValueError(f"busy override names unknown service {name!r}")
        return self


class ServiceStatus(BaseModel):
    """The state of one service as seen through its heartbeats.

    Args:
        service: Stable heartbeat name of the service.
        state: ``ok`` for a fresh heartbeat, ``stuck`` when it is alive but has
            worked on one message too long, ``down`` when heartbeats stopped,
            ``unknown`` when none arrived since the dashboard started.
        age_seconds: Age of the latest heartbeat, if any.
        busy_seconds: How long the service said it has been busy with one
            message; 0 while idle.
        busy_limit_seconds: The busy time after which the service is stuck.
        cpu_percent: Share of one CPU core the service process used between
            its last two heartbeats (above 100 with several busy threads), or
            ``None`` when unknown or the service is down.
        memory_mb: Resident memory of the service process in megabytes, or
            ``None`` when unknown or the service is down.
    """

    service: str
    state: ServiceState
    age_seconds: float | None = None
    busy_seconds: float = 0.0
    busy_limit_seconds: int
    cpu_percent: float | None = None
    memory_mb: float | None = None


class GroupLag(BaseModel):
    """How far a consumer group is behind the end of its topics.

    Args:
        group: Consumer group ID.
        total_lag: Unprocessed records over all partitions, or ``None`` when it
            could not be read.
        topics: Unprocessed records per topic.
        error: Why the lag could not be read, if it could not.
    """

    group: str
    total_lag: int | None = None
    topics: dict[str, int] = Field(default_factory=dict)
    error: str | None = None


class MonitoringReport(BaseModel):
    """Answer of the monitoring endpoint.

    Args:
        generated_at: Unix time of the report.
        heartbeats_listening: Whether the heartbeat listener is alive. When it
            is not, every state is stale.
        services: One status per monitored service.
        lag: One entry per watched consumer group.
    """

    generated_at: float
    heartbeats_listening: bool
    services: list[ServiceStatus]
    lag: list[GroupLag]
