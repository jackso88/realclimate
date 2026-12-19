"""CPU and memory figures of the current process, for heartbeats."""

import os
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

BYTES_PER_MB = 1024 * 1024
STATM_PATH = Path("/proc/self/statm")


@dataclass(frozen=True)
class ProcessSample:
    """One reading of the process load.

    Args:
        cpu_percent: Share of one CPU core used since the previous reading, so
            a process with several busy threads can exceed 100. ``None`` when
            there is not yet enough elapsed time to measure it.
        memory_mb: Resident memory in megabytes, or ``None`` where the
            platform does not provide it.
    """

    cpu_percent: float | None
    memory_mb: float | None


def read_resident_bytes(statm_path: Path = STATM_PATH) -> int | None:
    """Read the resident memory of the current process on Linux.

    Args:
        statm_path: The ``statm`` file of the process; replaceable in tests.

    Returns:
        Resident set size in bytes, or ``None`` if it cannot be read, for
        example on a platform without ``/proc``.
    """
    try:
        resident_pages = int(statm_path.read_text(encoding="ascii").split()[1])
        return resident_pages * os.sysconf("SC_PAGE_SIZE")
    except (OSError, ValueError, IndexError, AttributeError):
        return None


class ProcessMetrics:
    """Measure how much CPU and memory the current process uses.

    The standard library is enough: CPU time comes from ``time.process_time``
    (all threads of this process) and memory from ``/proc/self/statm``. Each
    service runs as one process in its container, so these figures describe the
    service. Child processes and the container's own overhead are not counted.

    Args:
        cpu_time: Source of the CPU seconds used by the process.
        clock: Monotonic clock in seconds.
        resident_bytes: Reader of the resident memory in bytes.
        min_interval_seconds: Shortest period over which CPU use is reported;
            a shorter one is too noisy to mean anything.
    """

    def __init__(
        self,
        cpu_time: Callable[[], float] = time.process_time,
        clock: Callable[[], float] = time.monotonic,
        resident_bytes: Callable[[], int | None] = read_resident_bytes,
        min_interval_seconds: float = 1.0,
    ) -> None:
        self._cpu_time = cpu_time
        self._clock = clock
        self._resident_bytes = resident_bytes
        self.min_interval_seconds = min_interval_seconds
        self._last_cpu = cpu_time()
        self._last_clock = clock()

    def sample(self) -> ProcessSample:
        """Take a reading and start the next measurement period.

        Returns:
            CPU use since the previous reading and the current memory. The CPU
            figure is ``None`` when less than ``min_interval_seconds`` passed,
            and then the period keeps running instead of restarting.
        """
        resident = self._resident_bytes()
        memory = None if resident is None else round(resident / BYTES_PER_MB, 1)
        now_cpu, now_clock = self._cpu_time(), self._clock()
        elapsed = now_clock - self._last_clock
        if elapsed < self.min_interval_seconds:
            return ProcessSample(cpu_percent=None, memory_mb=memory)
        cpu_percent = max(0.0, (now_cpu - self._last_cpu) / elapsed * 100)
        self._last_cpu, self._last_clock = now_cpu, now_clock
        return ProcessSample(cpu_percent=round(cpu_percent, 1), memory_mb=memory)
