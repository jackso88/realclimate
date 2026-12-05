"""Environment configuration for the analytics worker."""

import logging
import os

from pydantic import ValidationError

from app.analytics.models import AnalyticsSettings


def load_settings() -> AnalyticsSettings:
    """Load and validate the analytics worker settings from the environment.

    Returns:
        The validated settings.

    Raises:
        ValueError: If a variable is invalid. The message lists the offending
            variables without echoing any values, because the environment
            holds credentials.
    """
    try:
        return AnalyticsSettings.model_validate(dict(os.environ))
    except ValidationError as error:
        problems = "; ".join(
            f"{'.'.join(str(part) for part in item['loc'])}: {item['msg']}"
            for item in error.errors(include_input=False, include_url=False)
        )
        raise ValueError(f"Invalid analytics settings: {problems}") from error


def configure_logging(level: int = logging.INFO) -> None:
    """Configure the analytics worker's console logging.

    Args:
        level: Minimum severity to emit; defaults to ``logging.INFO``.
    """
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
