"""How the core joins its two inputs through Redis, and what failures do."""

import os
import socket
import threading

import pytest
from realclimate_contracts import topics

from tests.integration.catalogue_support import (
    CORE_GROUP,
    current_csv,
    current_row,
    item,
    sheet,
)
from tests.integration.kafka_support import end_offsets, rewind, wait_until_consumed
from tests.integration.support import migrate, redis_command

ROWS = sheet(item("A-1", price="90"))
EXPORT = current_csv([current_row("A-1")])


@pytest.fixture
def database(make_database, start_db_service) -> str:
    url = make_database(migrated=True)
    start_db_service(url)
    return url


def complete_run(pipeline) -> str:
    """Send both inputs of a new run and wait until the core is done."""
    run = pipeline.new_run()
    pipeline.send_reference(run, ROWS)
    pipeline.send_current(run, EXPORT)
    pipeline.settle()
    return run


@pytest.mark.parametrize("first", ["reference", "current"])
def test_the_first_input_waits_in_redis_even_across_a_restart(
    database, start_core, pipeline, redis_url, first
):
    core = start_core()
    run = pipeline.new_run()
    senders = [
        lambda: pipeline.send_reference(run, ROWS),
        lambda: pipeline.send_current(run, EXPORT),
    ]
    if first == "current":
        senders.reverse()

    senders[0]()
    pipeline.settle()

    assert pipeline.results(run) == []
    assert redis_command(redis_url, f"EXISTS core:pending:{run}") == ":1"

    assert core.terminate() == 0, core.output()
    start_core()
    senders[1]()
    pipeline.settle()

    assert len(pipeline.results(run)) == 1
    assert redis_command(redis_url, f"EXISTS core:pending:{run}") == ":0"


def test_a_redelivered_input_does_not_publish_again(database, start_core, pipeline):
    core = start_core()
    start = end_offsets(topics.CURRENT_DOWNLOADS)
    run = complete_run(pipeline)
    pipeline.send_current(run, EXPORT)
    pipeline.settle()
    assert core.terminate() == 0, core.output()
    rewind(CORE_GROUP, topics.CURRENT_DOWNLOADS, start)

    core = start_core()
    pipeline.settle()

    assert "Ignoring duplicate completed input" in core.output()
    assert len(pipeline.results(run)) == 1
    assert len(pipeline.notifications(run)) == 1


def test_a_broken_export_is_reported_and_the_next_run_works(
    database, start_core, pipeline
):
    start_core()
    broken = pipeline.new_run()
    pipeline.send_reference(broken, ROWS)
    pipeline.send_current(broken, b"\xff\xfe\x00")
    pipeline.settle()

    [failure] = pipeline.notifications(broken)
    assert failure.payload["error_type"] == "CurrentCatalogError"
    assert pipeline.results(broken) == []
    assert len(pipeline.results(complete_run(pipeline))) == 1


def test_a_database_outage_is_retried_until_it_ends(
    make_database, start_db_service, start_core, pipeline
):
    url = make_database()  # no tables yet: every database command fails
    start_db_service(url)
    core = start_core()
    run = pipeline.new_run()
    pipeline.send_reference(run, ROWS)
    pipeline.send_current(run, EXPORT)
    core.wait_for("Retrying Kafka record")

    migrate(url)
    pipeline.settle()

    assert len(pipeline.results(run)) == 1


def test_a_redis_error_reply_is_retried(database, start_core, pipeline, redis_url):
    core = start_core()
    run = pipeline.new_run()
    redis_command(redis_url, f"SET core:pending:{run} not-a-hash")
    pipeline.send_reference(run, ROWS)
    pipeline.send_current(run, EXPORT)
    core.wait_for("Retrying Kafka record")

    redis_command(redis_url, f"DEL core:pending:{run}")
    pipeline.settle()

    assert len(pipeline.results(run)) == 1


def _pipe(source: socket.socket, target: socket.socket) -> None:
    with source, target:
        while data := source.recv(65536):
            target.sendall(data)


def _forward(listener: socket.socket) -> None:
    """Pass connections on to the test Redis."""
    redis = os.environ["TEST_REDIS_URL"].split("//")[1].split("/")[0]
    host, port = redis.split(":")
    while True:
        try:
            client, _ = listener.accept()
        except OSError:
            return
        server = socket.create_connection((host, int(port)))
        for pair in ((client, server), (server, client)):
            threading.Thread(target=_pipe, args=pair, daemon=True).start()


def test_unreachable_redis_is_retried_until_it_answers(database, start_core, pipeline):
    with socket.socket() as listener:
        # Bound but not listening: connections are refused until listen().
        listener.bind(("127.0.0.1", 0))
        address = f"redis://127.0.0.1:{listener.getsockname()[1]}/0"
        core = start_core(CORE_PENDING_REDIS_URL=address)
        run = pipeline.new_run()
        pipeline.send_reference(run, ROWS)
        pipeline.send_current(run, EXPORT)
        core.wait_for("Retrying Kafka record")

        listener.listen()
        threading.Thread(target=_forward, args=(listener,), daemon=True).start()
        pipeline.settle()

        assert len(pipeline.results(run)) == 1
        listener.shutdown(socket.SHUT_RDWR)


@pytest.mark.xfail(
    strict=True,
    reason="Known bug: the lease of a killed worker makes core drop the redelivery",
)
def test_an_input_redelivered_after_a_killed_worker_is_processed(
    database, start_core, pipeline, redis_url
):
    start_core()
    run = pipeline.new_run()
    pipeline.send_reference(run, ROWS)
    pipeline.settle()
    # What a worker killed during processing leaves behind: its lease.
    redis_command(redis_url, f"SET core:pending:claim:{run} dead-worker EX 7200")

    pipeline.send_current(run, EXPORT)
    wait_until_consumed(CORE_GROUP, topics.CURRENT_DOWNLOADS)

    assert len(pipeline.results(run)) == 1
