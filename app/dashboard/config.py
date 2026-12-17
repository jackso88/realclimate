"""Environment configuration for the dashboard service."""

import logging
import os

from pydantic import ValidationError

from app.dashboard.models import DashboardSettings


def load_settings() -> DashboardSettings:
    """Load and validate the dashboard settings from the environment.

    Returns:
        The validated settings.

    Raises:
        ValueError: If a variable is invalid. The message lists the offending
            variables without echoing any values, because the environment
            holds credentials.
    """
    try:
        return DashboardSettings.model_validate(dict(os.environ))
    except ValidationError as error:
        problems = "; ".join(
            f"{'.'.join(str(part) for part in item['loc'])}: {item['msg']}"
            for item in error.errors(include_input=False, include_url=False)
        )
        raise ValueError(f"Invalid dashboard settings: {problems}") from error


def configure_logging(level: int = logging.INFO) -> None:
    """Configure the dashboard's console logging.

    Args:
        level: Minimum severity to emit; defaults to ``logging.INFO``.
    """
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
