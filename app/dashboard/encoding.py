"""JSON-ready encoding of the models that the database service returns."""

from decimal import Decimal
from typing import Any

from fastapi.encoders import jsonable_encoder
from pydantic import BaseModel


def encode(model: BaseModel) -> dict[str, Any]:
    """Turn a contract model into JSON-ready data with numbers for decimals.

    Money and quantities are exact decimals in the contracts. The charts need
    plain numbers, and the figures are estimates anyway, so they are sent as
    floats instead of strings.

    Args:
        model: Answer received from the database service.

    Returns:
        A dictionary that FastAPI can serialize.
    """
    return jsonable_encoder(model.model_dump(), custom_encoder={Decimal: float})
