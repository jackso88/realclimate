"""Service monitoring for the dashboard: heartbeat states and consumer lag."""

import logging
import math
import time
from collections.abc import Callable
from threading import Event, Lock, Thread
from typing import Any
from uuid import uuid4

from confluent_kafka import (
    Consumer,
    ConsumerGroupTopicPartitions,
    KafkaError,
    TopicPartition,
)
from confluent_kafka.admin import AdminClient
from realclimate_contracts import Envelope
from realclimate_contracts.topics import HEALTH_HEARTBEATS

from app.dashboard.models import GroupLag, MonitoringReport, ServiceStatus
from app.messaging.exceptions import MessagingError
from app.messaging.kafka import sanitize_error

logger = logging.getLogger(__name__)
METADATA_TIMEOUT_SECONDS = 10.0
STOP_TIMEOUT_SECONDS = 5.0
LAG_READER_GROUP = "dashboard-lag-reader"
# Offset that Kafka reports for a partition without a committed position.
NO_COMMITTED_OFFSET = -1001


class HeartbeatBoard:
    """Remember the latest heartbeat of every monitored service.

    Args:
        services: Heartbeat names to track; others are ignored.
        timeout_seconds: Heartbeat age after which a service is down.
        max_busy_seconds: Busy time after which a live service is stuck.
        busy_limits: Per-service replacements for ``max_busy_seconds``.
        clock: Source of the current Unix time; replaceable in tests.
    """

    def __init__(
        self,
        services: tuple[str, ...],
        timeout_seconds: int,
        max_busy_seconds: int,
        busy_limits: dict[str, int] | None = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.services = services
        self.timeout_seconds = timeout_seconds
        self.max_busy_seconds = max_busy_seconds
        self.busy_limits = busy_limits or {}
        self._clock = clock
        self._beats: dict[str, tuple[float, float, float | None, float | None]] = {}
        self._lock = Lock()

    def record(self, message: Envelope) -> bool:
        """Store a heartbeat envelope if it is valid and newer than the last.

        Args:
            message: Decoded record of the heartbeat topic.

        Returns:
            True when the heartbeat was stored.
        """
        if message.command != "heartbeat":
            return False
        service = message.payload.get("service")
        sent_at = message.payload.get("sent_at")
        if not isinstance(service, str) or service not in self.services:
            return False
        if isinstance(sent_at, bool) or not isinstance(sent_at, (int, float)):
            return False
        if not math.isfinite(sent_at):
            return False
        busy = message.payload.get("busy_seconds", 0)
        if isinstance(busy, bool) or not isinstance(busy, (int, float)):
            busy = 0.0
        elif not math.isfinite(busy) or busy < 0:
            busy = 0.0
        cpu = self._reported_load(message.payload.get("cpu_percent"))
        memory = self._reported_load(message.payload.get("memory_mb"))
        with self._lock:
            previous = self._beats.get(service)
            if previous is not None and sent_at <= previous[0]:
                return False
            self._beats[service] = (float(sent_at), float(busy), cpu, memory)
        return True

    @staticmethod
    def _reported_load(value: object) -> float | None:
        """Read an optional load figure; anything invalid counts as unknown.

        Args:
            value: The raw payload value.

        Returns:
            The figure as a float, or ``None`` when it is missing, not a
            finite non-negative number, or a boolean.
        """
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return None
        if not math.isfinite(value) or value < 0:
            return None
        return float(value)

    def snapshot(self) -> list[ServiceStatus]:
        """Describe every monitored service as of now.

        Returns:
            One status per service, in the configured order.
        """
        now = self._clock()
        with self._lock:
            beats = dict(self._beats)
        statuses = []
        for service in self.services:
            limit = self.busy_limits.get(service, self.max_busy_seconds)
            beat = beats.get(service)
            if beat is None:
                statuses.append(
                    ServiceStatus(
                        service=service, state="unknown", busy_limit_seconds=limit
                    )
                )
                continue
            sent_at, busy, cpu, memory = beat
            age = max(0.0, now - sent_at)
            if age > self.timeout_seconds:
                state = "down"
            elif busy > limit:
                state = "stuck"
            else:
                state = "ok"
            statuses.append(
                ServiceStatus(
                    service=service,
                    state=state,
                    age_seconds=round(age, 1),
                    busy_seconds=busy,
                    busy_limit_seconds=limit,
                    # A dead service's last figures would only mislead.
                    cpu_percent=None if state == "down" else cpu,
                    memory_mb=None if state == "down" else memory,
                )
            )
        return statuses


class HeartbeatListener:
    """Feed a :class:`HeartbeatBoard` from the heartbeat topic.

    The listener reads every partition without joining a consumer group,
    starting at the end of the topic: heartbeats repeat every few seconds, so
    older ones would only be stale.

    Args:
        client_configuration: Kafka client settings (brokers, SASL, TLS).
        board: Board that receives the heartbeats.
        topic: Heartbeat topic.
        consumer_factory: Builds a consumer from a settings dictionary;
            defaults to ``confluent_kafka.Consumer``.
        poll_timeout: Longest single wait for a record, in seconds.
    """

    def __init__(
        self,
        client_configuration: dict[str, Any],
        board: HeartbeatBoard,
        *,
        topic: str = HEALTH_HEARTBEATS,
        consumer_factory: Callable[[dict[str, Any]], Any] | None = None,
        poll_timeout: float = 0.5,
    ) -> None:
        self.client_configuration = client_configuration
        self.board = board
        self.topic = topic
        self._consumer_factory = consumer_factory or Consumer
        self._poll_timeout = poll_timeout
        self._thread: Thread | None = None
        self._stop_event = Event()

    @property
    def is_running(self) -> bool:
        """Whether the listener thread is alive."""
        return self._thread is not None and self._thread.is_alive()

    def start(self) -> None:
        """Position the consumer at the end of the topic and start listening.

        Raises:
            MessagingError: If the heartbeat topic does not exist.
            KafkaException: If the broker cannot be reached.
        """
        if self.is_running:
            return
        consumer = self._consumer_factory(
            {
                **self.client_configuration,
                # librdkafka requires a group ID even without a subscription;
                # nothing is ever committed under it.
                "group.id": f"dashboard-heartbeats-{uuid4()}",
                "enable.auto.commit": False,
            }
        )
        try:
            consumer.assign(self._end_of_topic(consumer))
        except Exception:
            consumer.close()
            raise
        self._stop_event.clear()
        self._thread = Thread(
            target=self._listen, args=(consumer,), name="heartbeats", daemon=True
        )
        self._thread.start()

    def stop(self) -> None:
        """Stop listening and close the consumer."""
        self._stop_event.set()
        if self._thread:
            self._thread.join(STOP_TIMEOUT_SECONDS)
        self._thread = None

    def _end_of_topic(self, consumer: Any) -> list[TopicPartition]:
        """Return every partition of the topic positioned at its end."""
        metadata = consumer.list_topics(self.topic, timeout=METADATA_TIMEOUT_SECONDS)
        topic = metadata.topics.get(self.topic)
        if topic is None or topic.error is not None or not topic.partitions:
            raise MessagingError(f"Topic {self.topic} is not available")
        positions = []
        for partition in sorted(topic.partitions):
            _, high = consumer.get_watermark_offsets(
                TopicPartition(self.topic, partition),
                timeout=METADATA_TIMEOUT_SECONDS,
            )
            positions.append(TopicPartition(self.topic, partition, high))
        return positions

    def _listen(self, consumer: Any) -> None:
        """Record heartbeats until stopped; close the consumer at the end."""
        try:
            while not self._stop_event.is_set():
                message = consumer.poll(self._poll_timeout)
                if message is None:
                    continue
                if message.error():
                    if message.error().code() != KafkaError._PARTITION_EOF:
                        logger.error("Heartbeat Kafka error: %s", message.error().str())
                    continue
                try:
                    self.board.record(Envelope.decode(message.value()))
                except Exception:
                    logger.warning("Ignoring an undecodable heartbeat", exc_info=True)
        except Exception:
            logger.exception("The heartbeat listener stopped unexpectedly")
        finally:
            consumer.close()


class LagReader:
    """Measure how far consumer groups are behind the end of their topics.

    Args:
        client_configuration: Kafka client settings (brokers, SASL, TLS).
        groups: Consumer groups to measure.
        admin_factory: Builds an admin client from a settings dictionary.
        consumer_factory: Builds a consumer from a settings dictionary; it is
            used only to read the end offsets of partitions.
    """

    def __init__(
        self,
        client_configuration: dict[str, Any],
        groups: tuple[str, ...],
        *,
        admin_factory: Callable[[dict[str, Any]], Any] = AdminClient,
        consumer_factory: Callable[[dict[str, Any]], Any] = Consumer,
    ) -> None:
        self.client_configuration = client_configuration
        self.groups = groups
        self._admin = admin_factory(client_configuration)
        self._consumer_factory = consumer_factory

    def read(self) -> list[GroupLag]:
        """Read the lag of every watched group.

        A group that cannot be read gets an error entry; it never hides the
        others.

        Returns:
            One entry per group, in the configured order.
        """
        consumer = self._consumer_factory(
            {**self.client_configuration, "group.id": LAG_READER_GROUP}
        )
        try:
            return [self._read_group(consumer, group) for group in self.groups]
        finally:
            consumer.close()

    def _read_group(self, consumer: Any, group: str) -> GroupLag:
        """Measure one group; fold any failure into the returned entry."""
        try:
            futures = self._admin.list_consumer_group_offsets(
                [ConsumerGroupTopicPartitions(group)]
            )
            committed = futures[group].result(METADATA_TIMEOUT_SECONDS)
            topics: dict[str, int] = {}
            for position in committed.topic_partitions:
                if position.offset <= NO_COMMITTED_OFFSET:
                    continue
                _, high = consumer.get_watermark_offsets(
                    TopicPartition(position.topic, position.partition),
                    timeout=METADATA_TIMEOUT_SECONDS,
                )
                topics[position.topic] = topics.get(position.topic, 0) + max(
                    0, high - position.offset
                )
        except Exception as error:
            logger.warning("Could not read the lag of group %s", group, exc_info=True)
            return GroupLag(group=group, error=sanitize_error(str(error)))
        return GroupLag(group=group, total_lag=sum(topics.values()), topics=topics)


class MonitoringService:
    """Combine heartbeat states and consumer lag into one report.

    Reading lag asks the broker several questions, so a reading is reused for a
    short time instead of being repeated for every page refresh.

    Args:
        board: Latest heartbeats.
        listener: Listener that feeds the board.
        lag_reader: Source of the consumer lag.
        lag_cache_seconds: How long a lag reading is reused.
        clock: Monotonic clock for the cache; replaceable in tests.
        wall_clock: Source of the Unix time of the report.
    """

    def __init__(
        self,
        board: HeartbeatBoard,
        listener: HeartbeatListener,
        lag_reader: LagReader,
        *,
        lag_cache_seconds: float = 15,
        clock: Callable[[], float] = time.monotonic,
        wall_clock: Callable[[], float] = time.time,
    ) -> None:
        self.board = board
        self.listener = listener
        self.lag_reader = lag_reader
        self.lag_cache_seconds = lag_cache_seconds
        self._clock = clock
        self._wall_clock = wall_clock
        self._lag: list[GroupLag] = []
        self._lag_read_at: float | None = None
        self._lag_lock = Lock()

    def report(self) -> MonitoringReport:
        """Build the current monitoring report."""
        return MonitoringReport(
            generated_at=self._wall_clock(),
            heartbeats_listening=self.listener.is_running,
            services=self.board.snapshot(),
            lag=self._current_lag(),
        )

    def _current_lag(self) -> list[GroupLag]:
        """Return a lag reading that is at most ``lag_cache_seconds`` old."""
        with self._lag_lock:
            now = self._clock()
            expired = (
                self._lag_read_at is None
                or now - self._lag_read_at >= self.lag_cache_seconds
            )
            if expired:
                self._lag = self.lag_reader.read()
                self._lag_read_at = now
            return list(self._lag)
