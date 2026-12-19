"""Tests for the process CPU and memory readings used in heartbeats."""

import pytest

from app.messaging.process_metrics import (
    STATM_PATH,
    ProcessMetrics,
    ProcessSample,
    read_resident_bytes,
)


class Clocks:
    """Advance CPU seconds and wall seconds independently."""

    def __init__(self):
        self.cpu = 10.0
        self.wall = 1000.0

    def cpu_time(self):
        return self.cpu

    def clock(self):
        return self.wall


def make_metrics(clocks, resident=50 * 1024 * 1024, **options):
    return ProcessMetrics(
        cpu_time=clocks.cpu_time,
        clock=clocks.clock,
        resident_bytes=lambda: resident,
        **options,
    )


def test_cpu_is_the_share_of_one_core_since_the_last_reading():
    clocks = Clocks()
    metrics = make_metrics(clocks)

    clocks.wall += 30
    clocks.cpu += 7.5

    assert metrics.sample().cpu_percent == 25.0


def test_a_busy_multithreaded_process_can_exceed_one_hundred_percent():
    clocks = Clocks()
    metrics = make_metrics(clocks)

    clocks.wall += 10
    clocks.cpu += 25

    assert metrics.sample().cpu_percent == 250.0


def test_each_reading_covers_only_the_time_since_the_previous_one():
    clocks = Clocks()
    metrics = make_metrics(clocks)
    clocks.wall += 10
    clocks.cpu += 10
    assert metrics.sample().cpu_percent == 100.0

    clocks.wall += 10
    clocks.cpu += 1

    assert metrics.sample().cpu_percent == 10.0


def test_a_reading_that_comes_too_soon_has_no_cpu_figure_and_keeps_the_period():
    clocks = Clocks()
    metrics = make_metrics(clocks, min_interval_seconds=5)
    clocks.wall += 2
    clocks.cpu += 1

    assert metrics.sample().cpu_percent is None

    clocks.wall += 8
    clocks.cpu += 4

    assert metrics.sample().cpu_percent == 50.0


def test_a_cpu_clock_that_goes_backwards_never_gives_a_negative_figure():
    clocks = Clocks()
    metrics = make_metrics(clocks)
    clocks.wall += 10
    clocks.cpu -= 3

    assert metrics.sample().cpu_percent == 0.0


def test_memory_is_reported_in_megabytes_with_one_decimal():
    clocks = Clocks()
    metrics = make_metrics(clocks, resident=int(85.26 * 1024 * 1024))

    assert metrics.sample().memory_mb == 85.3


def test_unknown_memory_does_not_stop_the_cpu_figure():
    clocks = Clocks()
    metrics = make_metrics(clocks, resident=None)
    clocks.wall += 10
    clocks.cpu += 1

    assert metrics.sample() == ProcessSample(cpu_percent=10.0, memory_mb=None)


def test_read_resident_bytes_multiplies_pages_by_the_page_size(tmp_path):
    statm = tmp_path / "statm"
    statm.write_text("5000 1234 300 10 0 800 0\n", encoding="ascii")

    import os

    assert read_resident_bytes(statm) == 1234 * os.sysconf("SC_PAGE_SIZE")


@pytest.mark.parametrize("content", [None, "", "5000", "5000 abc 1", "\x00"])
def test_read_resident_bytes_gives_none_for_missing_or_broken_files(tmp_path, content):
    statm = tmp_path / "statm"
    if content is not None:
        statm.write_text(content, encoding="ascii")

    assert read_resident_bytes(statm) is None


@pytest.mark.skipif(not STATM_PATH.exists(), reason="needs a Linux /proc")
def test_the_real_process_has_a_positive_memory_figure():
    assert read_resident_bytes() > 1024 * 1024


def test_the_default_sources_work_on_this_machine():
    sample = ProcessMetrics(min_interval_seconds=0).sample()

    assert sample.cpu_percent is not None and sample.cpu_percent >= 0
