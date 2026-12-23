"""The key that keeps the results of the core in the order of publication."""

from realclimate_contracts.topics import CORE_PROCESS_RESULTS

from app.core import consumer
from app.core.models import CoreSettings
from app.core.tests.test_core_consumer import (
    FakeBus,
    FakeDbClient,
    FakePendingInputs,
    make_current,
    make_output,
    make_reference,
)


def test_results_of_all_runs_share_one_partition_key(monkeypatch, tmp_path):
    monkeypatch.setattr(consumer, "process_catalogue", lambda *_: make_output())
    settings = CoreSettings(excluded_csv_path=tmp_path / "excluded.csv")
    bus = FakeBus()
    pending = FakePendingInputs()
    db = FakeDbClient()

    for run in ("pipeline-1", "pipeline-2"):
        consumer.handle_process(make_reference(run), bus, settings, pending, db)
        consumer.handle_process(make_current(run), bus, settings, pending, db)

    keys = [key for topic, _, key in bus.published if topic == CORE_PROCESS_RESULTS]
    assert keys == [consumer.CORE_RESULTS_KEY] * 2
