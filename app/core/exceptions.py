"""Domain exceptions raised by the catalog processing pipeline."""

from app.messaging.exceptions import RetryableMessageError


class CoreProcessingError(RuntimeError):
    """Base class for expected catalog processing failures."""


class SourceDataError(CoreProcessingError):
    """Raised when the supplier source file cannot be read or parsed."""


class CurrentCatalogError(CoreProcessingError):
    """Raised when the current product export cannot be loaded or saved."""


class PairInProgressError(RetryableMessageError):
    """Raised when another processing lease still holds a complete input pair.

    The record must not be committed: the lease may belong to a worker that was
    killed, and this record is then the only trigger left for the pair.
    """
