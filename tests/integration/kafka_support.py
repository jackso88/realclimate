"""Raw Kafka access for the tests: topics, records and consumer positions."""

import os
import time
from uuid import uuid4

from confluent_kafka import Consumer, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from realclimate_contracts import Envelope, topics

from app.messaging.config import load_client_settings

TIMEOUT = 30
# The same partition counts as ``kafka_init`` in compose.yaml; others have one.
PARTITIONS = {topics.CORE_PROCESS_RESULTS: 3}


def _config() -> dict:
    return load_client_settings(os.environ["KAFKA_BOOTSTRAP_SERVERS"]).to_dict()


def _consumer(group: str) -> Consumer:
    return Consumer({**_config(), "group.id": group, "enable.auto.commit": False})


def ensure_topics(*names: str) -> None:
    """Create the missing topics; the test broker creates none on its own.

    Args:
        *names: Topics that have to exist.
    """
    admin = AdminClient(_config())
    existing = admin.list_topics(timeout=TIMEOUT).topics
    missing = [
        NewTopic(name, PARTITIONS.get(name, 1), 1)
        for name in names
        if name not in existing
    ]
    if missing:
        for future in admin.create_topics(missing).values():
            future.result(timeout=TIMEOUT)


def _partitions(consumer: Consumer, topic: str) -> list[int]:
    return sorted(consumer.list_topics(topic, timeout=TIMEOUT).topics[topic].partitions)


def end_offsets(topic: str) -> dict[int, int]:
    """Return the offset the next record of every partition will get.

    Args:
        topic: Topic to inspect.

    Returns:
        End offset by partition number.
    """
    consumer = _consumer(f"it-inspect-{uuid4().hex}")
    try:
        return {
            partition: consumer.get_watermark_offsets(
                TopicPartition(topic, partition), timeout=TIMEOUT
            )[1]
            for partition in _partitions(consumer, topic)
        }
    finally:
        consumer.close()


def wait_until_consumed(group: str, topic: str, timeout: float = 60) -> None:
    """Wait until a consumer group has committed every record of a topic.

    Services commit after their handler, so the work is finished by then.

    Args:
        group: Consumer group of the service.
        topic: Topic the service reads.
        timeout: Longest wait in seconds.

    Raises:
        AssertionError: If records are still uncommitted when the time is up.
    """
    ends = end_offsets(topic)
    consumer = _consumer(group)
    wanted = [TopicPartition(topic, partition) for partition in ends]
    deadline = time.monotonic() + timeout
    try:
        while time.monotonic() < deadline:
            committed = consumer.committed(wanted, timeout=TIMEOUT)
            if all(
                ends[item.partition] == 0 or item.offset >= ends[item.partition]
                for item in committed
            ):
                return
            time.sleep(0.2)
    finally:
        consumer.close()
    raise AssertionError(f"{group} did not consume {topic} up to {ends}")


def rewind(group: str, topic: str, offsets: dict[int, int]) -> None:
    """Move a stopped group back, as if it had never committed those records.

    The helper joins the group as its only member, so the broker accepts the
    commit.

    Args:
        group: Consumer group without running members.
        topic: Topic whose position changes.
        offsets: Offset to read next, by partition number.

    Raises:
        AssertionError: If the group does not give the helper its partitions.
    """
    consumer = _consumer(group)
    try:
        consumer.subscribe([topic])
        deadline = time.monotonic() + TIMEOUT
        while len(consumer.assignment()) < len(offsets):
            assert time.monotonic() < deadline, f"Could not join {group}"
            consumer.poll(0.2)
        consumer.commit(
            offsets=[TopicPartition(topic, p, o) for p, o in offsets.items()],
            asynchronous=False,
        )
    finally:
        consumer.close()


def skip_to_end(group: str, topic: str) -> None:
    """Commit the end of a topic for a stopped group, without joining it.

    The broker accepts such a commit while the group has no members, and no
    rebalance is waited for.

    Args:
        group: Consumer group without running members.
        topic: Topic whose older records the group must never read.
    """
    consumer = _consumer(group)
    deadline = time.monotonic() + TIMEOUT
    try:
        offsets = [
            TopicPartition(topic, partition, offset)
            for partition, offset in end_offsets(topic).items()
        ]
        while True:
            try:
                consumer.commit(offsets=offsets, asynchronous=False)
                return
            except KafkaException:
                # The last member of the group may still be leaving.
                if time.monotonic() >= deadline:
                    raise
                time.sleep(0.2)
    finally:
        consumer.close()


def records_since(topic: str, offsets: dict[int, int]) -> list[Envelope]:
    """Read the records published after ``end_offsets`` was taken.

    Args:
        topic: Topic to read.
        offsets: Result of an earlier :func:`end_offsets` call.

    Returns:
        The envelopes, in partition order.

    Raises:
        AssertionError: If the records cannot be read in time.
    """
    ends = end_offsets(topic)
    remaining = sum(ends[p] - offsets.get(p, 0) for p in ends)
    received: list[Envelope] = []
    consumer = _consumer(f"it-read-{uuid4().hex}")
    try:
        consumer.assign(
            [TopicPartition(topic, p, offsets.get(p, 0)) for p in sorted(ends)]
        )
        deadline = time.monotonic() + TIMEOUT
        while len(received) < remaining:
            assert time.monotonic() < deadline, f"Could not read {topic}"
            message = consumer.poll(0.5)
            if message is None or message.error():
                continue
            received.append(Envelope.decode(message.value()))
    finally:
        consumer.close()
    return received
