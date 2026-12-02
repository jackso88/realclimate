"""Compatibility alias for the Kafka topic registry.

Topic names are owned by the ``realclimate-contracts`` package. Nothing in this
repository imports this module any more: it can be deleted
(``git rm app/messaging/topics.py``).
"""

from realclimate_contracts.topics import *  # noqa: F401,F403
