"""Validated settings for the analytics service."""

from pydantic import BaseModel, ConfigDict, Field


class AnalyticsSettings(BaseModel):
    """Environment settings for the analytics worker.

    Args:
        bootstrap_servers: Comma-separated Kafka broker addresses.
    """

    model_config = ConfigDict(
        extra="ignore", str_strip_whitespace=True, populate_by_name=True
    )

    bootstrap_servers: str = Field(
        default="localhost:9092",
        validation_alias="KAFKA_BOOTSTRAP_SERVERS",
        min_length=1,
    )
