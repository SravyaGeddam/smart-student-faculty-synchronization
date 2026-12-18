from __future__ import annotations

import argparse
import csv
import json
import queue
import threading
import time
from datetime import datetime
from pathlib import Path
from typing import IO, Any, Callable, Dict, List, Optional, Union

from simulation import (
    EventType,
    FacultyState,
    SimulationConfig,
    SimulationController,
    SimulationEvent,
    Subscription,
)

__all__ = ["SimulationLogger", "CSV_FIELDS"]

CSV_FIELDS: List[str] = [
    "sequence",
    "timestamp",
    "iso_time",
    "elapsed",
    "event_type",
    "actor",
    "student_id",
    "message",
    "waiting_students",
    "faculty_state",
    "queue_snapshot",
    "being_helped",
    "capacity",
    "duration",
]

_MAX_STORED_ERRORS = 100


class SimulationLogger:
    """Writes simulation events to CSV and/or JSON Lines (thread-safe)."""

    def __init__(
        self,
        controller: Optional[SimulationController] = None,
        path: Union[str, Path, None] = None,
        fmt: str = "csv",
        *,
        name: str = "logger",
        flush_every: int = 1,
        poll_interval: float = 0.2,
    ) -> None:
        """Create the logger (no file is opened yet).

        Args:
            controller: Controller to subscribe to (optional for manual use).
            path: Base file path WITHOUT extension; ``.csv`` / ``.jsonl`` is
                added. Default: ``simulation_log_<date>_<time>``.
            fmt: ``"csv"``, ``"jsonl"`` or ``"both"``.
            name: Name of the backend subscription.
            flush_every: Flush the files after this many events. Important
                events (errors, stop) are always flushed at once.
            poll_interval: Wake-up timeout of the blocking ``get`` so the
                worker can notice a stop request (not a busy loop).

        Raises:
            ValueError: Bad ``fmt``, ``flush_every`` or ``poll_interval``.
        """
        if fmt not in ("csv", "jsonl", "both"):
            raise ValueError('fmt must be "csv", "jsonl" or "both"')
        if flush_every < 1:
            raise ValueError("flush_every must be >= 1")
        if poll_interval <= 0:
            raise ValueError("poll_interval must be > 0")

        base = Path(path) if path is not None else Path(
            time.strftime("simulation_log_%Y%m%d_%H%M%S")
        )
        self._csv_path: Optional[Path] = (
            Path(str(base) + ".csv") if fmt in ("csv", "both") else None
        )
        self._jsonl_path: Optional[Path] = (
            Path(str(base) + ".jsonl") if fmt in ("jsonl", "both") else None
        )
        self._controller: Optional[SimulationController] = controller
        self._name: str = name
        self._flush_every: int = flush_every
        self._poll_interval: float = poll_interval

        self._lock: threading.Lock = threading.Lock()          # guards files + counters
        self._control_lock: threading.Lock = threading.Lock()  # start()/stop()
        self._csv_file: Optional[IO[str]] = None
        self._csv_writer: Optional["csv.DictWriter[str]"] = None
        self._jsonl_file: Optional[IO[str]] = None
        self._is_open: bool = False
        self._events_logged: int = 0
        self._since_flush: int = 0
        self._errors: List[Exception] = []

        self._thread: Optional[threading.Thread] = None
        self._subscription: Optional[Subscription] = None
        self._stop_requested: threading.Event = threading.Event()
        self._finished: threading.Event = threading.Event()

    # ------------------------------------------------------------------
    # Properties
    # ------------------------------------------------------------------
    @property
    def paths(self) -> List[Path]:
        """The log file paths this logger writes."""
        return [p for p in (self._csv_path, self._jsonl_path) if p is not None]

    @property
    def events_logged(self) -> int:
        """Number of events written so far."""
        with self._lock:
            return self._events_logged

    @property
    def is_open(self) -> bool:
        """``True`` while the log files are open."""
        with self._lock:
            return self._is_open

    @property
    def is_running(self) -> bool:
        """``True`` while the background thread is alive."""
        thread = self._thread
        return thread is not None and thread.is_alive()

    @property
    def errors(self) -> tuple:
        """Exceptions raised while logging (empty if all is well)."""
        with self._lock:
            return tuple(self._errors)

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------
    def open(self) -> None:
        """Open the log file(s) and write the CSV header. Idempotent.

        Raises:
            OSError: If a file cannot be created (nothing is left open).
        """
        with self._lock:
            if self._is_open:
                return
            try:
                if self._csv_path is not None:
                    self._csv_path.parent.mkdir(parents=True, exist_ok=True)
                    self._csv_file = open(self._csv_path, "w", newline="", encoding="utf-8")
                    self._csv_writer = csv.DictWriter(self._csv_file, fieldnames=CSV_FIELDS)
                    self._csv_writer.writeheader()
                if self._jsonl_path is not None:
                    self._jsonl_path.parent.mkdir(parents=True, exist_ok=True)
                    self._jsonl_file = open(self._jsonl_path, "w", encoding="utf-8")
            except OSError:
                self._close_files_locked()      # do not leak a half-opened set
                raise
            self._is_open = True
            self._events_logged = 0
            self._since_flush = 0

    def start(self) -> None:
        """Open the files, subscribe to the controller, start the worker thread.

        Call BEFORE ``controller.start()`` so no event is missed. If a file
        cannot be opened, ``OSError`` is raised here, before subscribing.

        Raises:
            RuntimeError: No controller, already started, or the backend
                event bus is already closed.
            OSError: A log file could not be created.
        """
        if self._controller is None:
            raise RuntimeError("no controller given; use open() and log_event() manually")
        with self._control_lock:
            if self._thread is not None:
                raise RuntimeError("logger already started")
            self.open()
            try:
                self._subscription = self._controller.subscribe(self._name)
            except Exception:
                self.close()
                raise
            self._stop_requested.clear()
            self._finished.clear()
            self._thread = threading.Thread(
                target=self._run, name=f"{self._name}-worker", daemon=True
            )
            self._thread.start()

    def stop(self, timeout: float = 5.0) -> bool:
        """Stop the worker, flush and close the files. Idempotent.

        Events already waiting in the queue are still written first, so call
        it after ``controller.stop()``.

        Returns:
            ``True`` if the worker thread ended in time.
        """
        with self._control_lock:
            thread, subscription = self._thread, self._subscription
        if thread is not None:
            self._stop_requested.set()
            thread.join(timeout=timeout)
        if subscription is not None:
            subscription.close()
        self.close()
        return thread is None or not thread.is_alive()

    def wait_until_finished(self, timeout: Optional[float] = None) -> bool:
        """Block until ``SIMULATION_STOPPED`` was written (or the worker ended)."""
        return self._finished.wait(timeout)

    def close(self) -> None:
        """Flush and close the files. Idempotent. ``log_event`` fails afterwards."""
        with self._lock:
            self._close_files_locked()

    # ------------------------------------------------------------------
    # Writing
    # ------------------------------------------------------------------
    def log_event(self, event: SimulationEvent) -> None:
        """Write one event to every open file (thread-safe).

        Raises:
            RuntimeError: If the logger is not open.
        """
        record = self._to_record(event)
        with self._lock:
            if not self._is_open:
                raise RuntimeError("logger is not open (call start() or open() first)")
            if self._csv_writer is not None:
                row = dict(record)
                row["queue_snapshot"] = " ".join(str(i) for i in record["queue_snapshot"])
                self._csv_writer.writerow(row)
            if self._jsonl_file is not None:
                self._jsonl_file.write(json.dumps(record, ensure_ascii=False) + "\n")
            self._events_logged += 1
            self._since_flush += 1
            important = event.event_type in (
                EventType.WORKER_ERROR,
                EventType.SIMULATION_STOPPED,
            )
            if important or self._since_flush >= self._flush_every:
                self._flush_locked()

    # ------------------------------------------------------------------
    # Internals
    # ------------------------------------------------------------------
    @staticmethod
    def _to_record(event: SimulationEvent) -> Dict[str, Any]:
        """``event.to_dict()`` plus a readable ``iso_time`` after ``timestamp``."""
        record: Dict[str, Any] = {}
        for key, value in event.to_dict().items():
            record[key] = value
            if key == "timestamp":
                record["iso_time"] = (
                    datetime.fromtimestamp(event.timestamp)
                    .astimezone()
                    .isoformat(timespec="milliseconds")
                )
        return record

    def _flush_locked(self) -> None:
        """Flush open files (caller holds the lock)."""
        if self._csv_file is not None:
            self._csv_file.flush()
        if self._jsonl_file is not None:
            self._jsonl_file.flush()
        self._since_flush = 0

    def _close_files_locked(self) -> None:
        """Flush and close every file (caller holds the lock)."""
        for handle in (self._csv_file, self._jsonl_file):
            if handle is not None:
                try:
                    handle.flush()
                finally:
                    handle.close()
        self._csv_file = None
        self._csv_writer = None
        self._jsonl_file = None
        self._is_open = False

    def _record_error(self, exc: Exception) -> None:
        with self._lock:
            if len(self._errors) < _MAX_STORED_ERRORS:
                self._errors.append(exc)

    def _run(self) -> None:
        """Worker thread: block on the subscription, write, repeat."""
        subscription = self._subscription
        assert subscription is not None
        try:
            while True:
                try:
                    event = subscription.get(timeout=self._poll_interval)
                except queue.Empty:
                    if self._stop_requested.is_set():
                        break
                    continue
                try:
                    self.log_event(event)
                except Exception as exc:       # noqa: BLE001 - make errors observable
                    self._record_error(exc)
                if event.event_type is EventType.SIMULATION_STOPPED:
                    break
        finally:
            self._finished.set()


# ======================================================================
# Self-tests  (run: python logger.py --selftest)
# ======================================================================
def _make_event(
    sequence: int,
    elapsed: float,
    event_type: EventType,
    *,
    student: Optional[int] = None,
    waiting: int = 0,
    faculty: FacultyState = FacultyState.AWAKE,
) -> SimulationEvent:
    return SimulationEvent(
        sequence=sequence,
        timestamp=1_700_000_000.0 + elapsed,
        elapsed=elapsed,
        event_type=event_type,
        actor="test",
        message=event_type.value,
        waiting_students=waiting,
        faculty_state=faculty,
        queue_snapshot=tuple(range(3, 3 + waiting)),
        capacity=3,
        student_id=student,
    )


def test_file_formats_and_closing() -> None:
    """Hand-made events: CSV/JSONL content, header, blanks, closed-file error."""
    import os
    import tempfile

    with tempfile.TemporaryDirectory() as tmp:
        base = os.path.join(tmp, "sub", "unit")            # folder is created
        log = SimulationLogger(None, base, fmt="both")
        log.open()
        log.open()                                          # idempotent
        events = [
            _make_event(1, 0.0, EventType.SIMULATION_STARTED),
            _make_event(2, 0.5, EventType.STUDENT_SEATED, student=3, waiting=2),
            _make_event(3, 1.0, EventType.SIMULATION_STOPPED, faculty=FacultyState.STOPPED),
        ]
        for event in events:
            log.log_event(event)
        assert log.events_logged == 3 and log.is_open
        log.close()
        log.close()                                          # idempotent
        assert not log.is_open
        try:
            log.log_event(events[0])
        except RuntimeError:
            pass
        else:
            raise AssertionError("log_event after close must raise RuntimeError")

        with open(base + ".csv", newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            assert reader.fieldnames == CSV_FIELDS
            rows = list(reader)
        assert len(rows) == 3
        assert rows[0]["student_id"] == "" and rows[0]["event_type"] == "simulation_started"
        assert rows[1]["student_id"] == "3" and rows[1]["queue_snapshot"] == "3 4"
        assert rows[1]["iso_time"].startswith("2023-")
        assert rows[2]["faculty_state"] == "stopped"

        with open(base + ".jsonl", encoding="utf-8") as f:
            records = [json.loads(line) for line in f]
        assert [r["sequence"] for r in records] == [1, 2, 3]
        assert records[0]["student_id"] is None
        assert records[1]["queue_snapshot"] == [3, 4] and "iso_time" in records[1]


def test_bad_path_fails_before_subscribing() -> None:
    """An unusable path raises OSError from start() and leaves nothing open."""
    import os
    import tempfile

    controller = SimulationController(SimulationConfig.fast(num_students=2))
    with tempfile.TemporaryDirectory() as tmp:
        os.mkdir(os.path.join(tmp, "bad.csv"))              # a folder, not a file
        log = SimulationLogger(controller, os.path.join(tmp, "bad"), fmt="csv")
        try:
            log.start()
        except OSError:
            pass
        else:
            raise AssertionError("expected OSError")
        assert not log.is_open and not log.is_running
    assert controller.stop() is True                        # never started: fine


def test_live_run_independent_subscribers() -> None:
    """Logger gets every event even if another subscriber drains its own queue."""
    import os
    import tempfile

    config = SimulationConfig(
        programming_interval=(0.02, 0.08),
        consultation_interval=(0.03, 0.08),
        random_seed=3,
    )
    controller = SimulationController(config)
    noisy = controller.subscribe("noisy")                   # will be drained mid-run
    witness = controller.subscribe("witness")               # untouched until the end
    with tempfile.TemporaryDirectory() as tmp:
        base = os.path.join(tmp, "live")
        log = SimulationLogger(controller, base, fmt="both", flush_every=5)
        log.start()
        controller.start()
        threading.Event().wait(0.7)
        assert len(noisy.drain()) > 0                       # steals only from itself
        threading.Event().wait(0.5)
        assert controller.stop() is True
        assert log.wait_until_finished(5.0)
        assert log.stop() is True
        total = len(witness.drain())
        assert total > 0 and log.events_logged == total
        with open(base + ".csv", newline="", encoding="utf-8") as f:
            assert len(list(csv.DictReader(f))) == total
        with open(base + ".jsonl", encoding="utf-8") as f:
            lines = [json.loads(line) for line in f]
        assert len(lines) == total
        assert lines[0]["event_type"] == "simulation_started"
        assert lines[-1]["event_type"] == "simulation_stopped"
    assert not log.errors and not log.is_running and not log.is_open
    assert controller.alive_workers() == 0 and not controller.errors


ALL_TESTS: List[Callable[[], None]] = [
    test_file_formats_and_closing,
    test_bad_path_fails_before_subscribing,
    test_live_run_independent_subscribers,
]


def main(argv: Optional[List[str]] = None) -> int:
    """``python logger.py --selftest`` or a short demo that writes a log."""
    parser = argparse.ArgumentParser(description="Logger demo / self-tests")
    parser.add_argument("--selftest", action="store_true")
    parser.add_argument("--duration", type=float, default=3.0)
    parser.add_argument("--path", default=None, help="base path without extension")
    parser.add_argument("--fmt", default="both", choices=["csv", "jsonl", "both"])
    args = parser.parse_args(argv)

    if args.selftest:
        for test in ALL_TESTS:
            test()
            print(f"PASS: {test.__name__}")
        return 0

    controller = SimulationController(SimulationConfig.fast())
    log = SimulationLogger(controller, args.path, fmt=args.fmt)
    log.start()
    controller.start()
    try:
        controller.wait_until_stopped(args.duration)
    except KeyboardInterrupt:
        print("\nInterrupted: stopping ...")
    finally:
        clean = controller.stop()
    log.wait_until_finished(5.0)
    log.stop()
    print(f"Logged {log.events_logged} events to: " + ", ".join(str(p) for p in log.paths))
    return 0 if clean and not log.errors else 1


if __name__ == "__main__":
    raise SystemExit(main())
