"""Shared reply listener that lets many threads run Kafka request/reply calls."""

import logging
from collections.abc import Callable
from concurrent.futures import Future
from concurrent.futures import TimeoutError as FutureTimeoutError
from threading import Event, Lock, Thread
from typing import Any
from uuid import uuid4

from confluent_kafka import Consumer, KafkaError, TopicPartition
from realclimate_contracts import Envelope

from app.messaging.exceptions import (
    MessagingError,
    RemoteServiceError,
    RequestTimeoutError,
)
from app.messaging.kafka import KafkaBus, sanitize_error

logger = logging.getLogger(__name__)
DEFAULT_REQUEST_TIMEOUT_SECONDS = 120.0
DEFAULT_POLL_TIMEOUT_SECONDS = 0.5
METADATA_TIMEOUT_SECONDS = 10.0
STOP_TIMEOUT_SECONDS = 5.0


class ReplyRouter:
    """Route replies from one topic to many concurrent request/reply callers.

    ``KafkaBus.request`` opens a new consumer with a fixed group for every call.
    That works for a worker that asks one question at a time, but parallel
    callers (the dashboard serves several HTTP requests at once) would share one
    group on a single-partition reply topic: Kafka gives the partition to only
    one of them, the others wait for a rebalance, and replies are lost.

    The router instead keeps one long-lived consumer that reads every partition
    of the reply topic without a consumer group membership. A background thread
    matches each reply to the waiting caller by correlation ID.

    The router starts reading at the end of the topic, so replies that were
    published before it started are never seen. That is intended: only replies
    to requests sent by this process matter.

    Args:
        bus: Kafka bus used to publish requests; its client settings also
            configure the reply consumer.
        response_topic: The only topic on which replies are expected.
        consumer_factory: Callable that builds a consumer from a settings
            dictionary; defaults to ``confluent_kafka.Consumer``.
        poll_timeout: Longest single wait for a record, in seconds. It also
            bounds how long :meth:`stop` has to wait for the listener.
    """

    def __init__(
        self,
        bus: KafkaBus,
        response_topic: str,
        *,
        consumer_factory: Callable[[dict[str, Any]], Any] | None = None,
        poll_timeout: float = DEFAULT_POLL_TIMEOUT_SECONDS,
    ) -> None:
        self.bus = bus
        self.response_topic = response_topic
        self._consumer_factory = consumer_factory or Consumer
        self._poll_timeout = poll_timeout
        self._thread: Thread | None = None
        self._stop_event = Event()
        self._pending: dict[str, Future[Envelope]] = {}
        self._lock = Lock()

    @property
    def is_running(self) -> bool:
        """Whether the listener thread is alive and able to deliver replies."""
        return self._thread is not None and self._thread.is_alive()

    def start(self) -> None:
        """Position the consumer at the end of the topic and start listening.

        Calling it on a running router does nothing.

        Raises:
            MessagingError: If the reply topic does not exist or has no
                partitions.
            KafkaException: If the broker cannot be reached.
        """
        if self.is_running:
            return
        consumer = self._consumer_factory(
            {
                **self.bus.client_configuration,
                # librdkafka requires a group ID even when partitions are
                # assigned manually; nothing is ever committed under it.
                "group.id": f"reply-router-{uuid4()}",
                "enable.auto.commit": False,
                "max.partition.fetch.bytes": 80_000_000,
            }
        )
        try:
            consumer.assign(self._end_of_topic(consumer))
        except Exception:
            consumer.close()
            raise
        self._stop_event.clear()
        self._thread = Thread(
            target=self._listen,
            args=(consumer,),
            name="reply-router",
            daemon=True,
        )
        self._thread.start()

    def stop(self) -> None:
        """Stop listening, close the consumer, and fail every waiting caller."""
        self._stop_event.set()
        if self._thread:
            self._thread.join(STOP_TIMEOUT_SECONDS)
        self._thread = None
        self._fail_pending("The reply router was stopped")

    def request(
        self,
        request_topic: str,
        response_topic: str,
        command: str,
        payload: dict,
        *,
        timeout: float = DEFAULT_REQUEST_TIMEOUT_SECONDS,
        response_group: str | None = None,
    ) -> Envelope:
        """Publish a request and wait for its correlated reply.

        The signature matches :meth:`KafkaBus.request`, so a router can stand in
        for the bus wherever a client only calls ``request``.

        Args:
            request_topic: Topic consumed by the target service.
            response_topic: Topic on which the reply is expected; it must be
                the topic this router listens to.
            command: Operation name sent in the request envelope.
            payload: JSON-serializable request data.
            timeout: Maximum wait for the reply, in seconds.
            response_group: Ignored. Accepted only for compatibility with
                :meth:`KafkaBus.request`, because the router uses no group.

        Returns:
            The reply envelope matching the generated correlation ID.

        Raises:
            ValueError: If ``response_topic`` is not the router's topic.
            MessagingError: If the router is not running or stops while the
                caller waits.
            RemoteServiceError: If the target service returns an error.
            RequestTimeoutError: If no reply arrives in time.
        """
        if response_topic != self.response_topic:
            raise ValueError(
                f"This router listens to {self.response_topic}, not {response_topic}"
            )
        if not self.is_running:
            raise MessagingError("The reply router is not running")
        correlation_id = str(uuid4())
        future: Future[Envelope] = Future()
        with self._lock:
            self._pending[correlation_id] = future
        try:
            self.bus.publish(
                request_topic,
                Envelope.create(
                    command,
                    payload,
                    correlation_id=correlation_id,
                    reply_to=response_topic,
                ),
                key=correlation_id,
            )
            try:
                response = future.result(timeout)
            except FutureTimeoutError as error:
                raise RequestTimeoutError(
                    f"Timed out waiting for {response_topic} response to {command}"
                ) from error
        finally:
            with self._lock:
                self._pending.pop(correlation_id, None)
        if response.error:
            raise RemoteServiceError(sanitize_error(response.error))
        return response

    def _end_of_topic(self, consumer: Any) -> list[TopicPartition]:
        """Return every partition of the reply topic at its current end.

        Explicit end offsets, rather than the ``OFFSET_END`` marker, mean the
        position is fixed before any request is published, so a fast reply can
        never fall in the gap before the consumer starts fetching.

        Args:
            consumer: Consumer used to read topic metadata and watermarks.

        Returns:
            One positioned partition for each partition of the topic.

        Raises:
            MessagingError: If the topic is missing or has no partitions.
        """
        metadata = consumer.list_topics(
            self.response_topic, timeout=METADATA_TIMEOUT_SECONDS
        )
        topic = metadata.topics.get(self.response_topic)
        if topic is None or topic.error is not None or not topic.partitions:
            raise MessagingError(f"Topic {self.response_topic} is not available")
        positions = []
        for partition in sorted(topic.partitions):
            _, high = consumer.get_watermark_offsets(
                TopicPartition(self.response_topic, partition),
                timeout=METADATA_TIMEOUT_SECONDS,
            )
            positions.append(TopicPartition(self.response_topic, partition, high))
        return positions

    def _listen(self, consumer: Any) -> None:
        """Deliver replies to waiting callers until stopped or broken.

        Kafka errors reported by ``poll`` are logged and skipped: the client
        library recovers from transient ones, and callers time out meanwhile.
        An exception that escapes ``poll`` ends the listener and fails every
        waiting caller, so none of them hangs until its timeout.

        Args:
            consumer: Consumer positioned at the end of the reply topic. It is
                closed when the listener ends.
        """
        try:
            while not self._stop_event.is_set():
                message = consumer.poll(self._poll_timeout)
                if message is None:
                    continue
                if message.error():
                    if message.error().code() != KafkaError._PARTITION_EOF:
                        logger.error(
                            "Reply router Kafka error: %s", message.error().str()
                        )
                    continue
                self._deliver(message.value())
        except Exception:
            logger.exception("The reply router stopped after an unexpected failure")
            self._fail_pending("The reply router stopped unexpectedly")
        finally:
            consumer.close()

    def _deliver(self, value: bytes) -> None:
        """Hand a reply to the caller waiting for its correlation ID.

        Records that cannot be decoded, or that nobody waits for (late replies
        and replies to other processes), are dropped.

        Args:
            value: Raw record value read from the reply topic.
        """
        try:
            response = Envelope.decode(value)
        except Exception:
            logger.warning("Ignoring an undecodable reply record", exc_info=True)
            return
        with self._lock:
            future = self._pending.pop(response.correlation_id, None)
        if future is not None:
            future.set_result(response)

    def _fail_pending(self, reason: str) -> None:
        """Wake every waiting caller with an error.

        Args:
            reason: Message of the error the callers receive.
        """
        with self._lock:
            futures = list(self._pending.values())
            self._pending.clear()
        for future in futures:
            future.set_exception(MessagingError(reason))
