from __future__ import annotations

import argparse
import queue
import threading
import time
from collections import deque
from typing import Any, Callable, Deque, Dict, List, Optional, Set, Tuple

from simulation import (
    EventType,
    FacultyState,
    SimulationConfig,
    SimulationController,
    SimulationEvent,
    SimulationStatus,
    Subscription,
)

__all__ = ["SimulationStatistics"]


class SimulationStatistics:
    """Collects statistics from simulation events (thread-safe).

    Two ways to feed it:

    * Normal: ``start()`` subscribes to the controller and a background
      thread calls :meth:`process_event` for you.
    * Manual (tests): create it without a controller and call
      :meth:`process_event` yourself.

    Every time value is in seconds and comes from ``event.elapsed`` (the
    backend's monotonic clock, zero at ``controller.start()``). Values that
    cannot be calculated yet are ``None`` (for example the average waiting
    time before anybody was called).
    """

    def __init__(
        self,
        controller: Optional[SimulationController] = None,
        *,
        num_students: Optional[int] = None,
        capacity: Optional[int] = None,
        name: str = "statistics",
        max_history: int = 5000,
        poll_interval: float = 0.2,
    ) -> None:
        """Create the statistics collector.

        Args:
            controller: The controller to subscribe to (optional for tests).
            num_students: Total students. Taken from ``controller.config``
                when a controller is given.
            capacity: Waiting chairs. Taken from ``controller.config`` too.
            name: Name of the backend subscription.
            max_history: Max samples kept for the queue-occupancy history.
            poll_interval: How often the worker wakes up (seconds) to check
                whether it was asked to stop. It is a wake-up timeout of a
                blocking ``get``, not a busy loop.
        """
        if max_history < 1:
            raise ValueError("max_history must be >= 1")
        if poll_interval <= 0:
            raise ValueError("poll_interval must be > 0")
        if controller is not None:
            if num_students is None:
                num_students = controller.config.num_students
            if capacity is None:
                capacity = controller.config.waiting_chairs

        self._controller: Optional[SimulationController] = controller
        self._name: str = name
        self._max_history: int = max_history
        self._poll_interval: float = poll_interval
        self._configured_students: Optional[int] = num_students
        self._configured_capacity: Optional[int] = capacity

        self._lock: threading.Lock = threading.Lock()          # guards all data
        self._control_lock: threading.Lock = threading.Lock()  # start()/stop()
        self._thread: Optional[threading.Thread] = None
        self._subscription: Optional[Subscription] = None
        self._stop_requested: threading.Event = threading.Event()
        self._finished: threading.Event = threading.Event()
        self._errors: List[Exception] = []
        self._started_late: bool = False

        self._reset_locked()

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------
    def start(self) -> None:
        """Subscribe to the controller and start the background thread.

        Call this BEFORE ``controller.start()`` so no event is missed.

        Raises:
            RuntimeError: No controller, already started, or the backend
                event bus is already closed (simulation already stopped).
        """
        if self._controller is None:
            raise RuntimeError("no controller given; call process_event() manually")
        with self._control_lock:
            if self._thread is not None:
                raise RuntimeError("statistics already started")
            if self._controller.status is not SimulationStatus.CREATED:
                self._started_late = True      # early events may be missing
            self._subscription = self._controller.subscribe(self._name)
            self._stop_requested.clear()
            self._finished.clear()
            self._thread = threading.Thread(
                target=self._run, name=f"{self._name}-worker", daemon=True
            )
            self._thread.start()

    def stop(self, timeout: float = 5.0) -> bool:
        """Stop the worker thread and close the subscription. Idempotent.

        Events already waiting in the queue are still processed first, so it
        is safe (and recommended) to call this after ``controller.stop()``.

        Returns:
            ``True`` if the worker thread ended in time.
        """
        with self._control_lock:
            thread, subscription = self._thread, self._subscription
        if thread is None:
            return True
        self._stop_requested.set()
        thread.join(timeout=timeout)
        if subscription is not None:
            subscription.close()
        return not thread.is_alive()

    def wait_until_finished(self, timeout: Optional[float] = None) -> bool:
        """Block until ``SIMULATION_STOPPED`` was processed (or the worker ended).

        Call it after ``controller.stop()`` and before the final
        ``get_summary()``, because the worker may still be reading events.

        Returns:
            ``True`` if finished, ``False`` on timeout.
        """
        return self._finished.wait(timeout)

    @property
    def is_running(self) -> bool:
        """``True`` while the background thread is alive."""
        thread = self._thread
        return thread is not None and thread.is_alive()

    @property
    def errors(self) -> Tuple[Exception, ...]:
        """Exceptions raised while processing events (empty if all is well)."""
        with self._lock:
            return tuple(self._errors)

    @property
    def events_processed(self) -> int:
        """How many events have been processed so far."""
        with self._lock:
            return self._events_seen

    def reset(self) -> None:
        """Forget all collected numbers (thread-safe).

        The backend controller is single-use, so this is mostly useful for
        tests or when re-using the object with manually fed events.
        """
        with self._lock:
            self._reset_locked()
            self._errors.clear()

    # ------------------------------------------------------------------
    # Event processing
    # ------------------------------------------------------------------
    def process_event(self, event: SimulationEvent) -> None:
        """Update the statistics with one event (thread-safe, read-only).

        Time values are accumulated BETWEEN consecutive events: the time since
        the previous event is credited to the faculty state and queue length
        that the previous event reported.
        """
        with self._lock:
            self._advance_time_locked(event)
            self._events_seen += 1
            etype = event.event_type
            sid = event.student_id
            if sid is not None:
                self._seen_students.add(sid)

            if etype is EventType.STUDENT_PROGRAMMING:
                self._programming_started += 1
            elif etype is EventType.STUDENT_ARRIVED:
                self._arrivals += 1
            elif etype is EventType.STUDENT_SEATED:
                self._seated += 1
                if sid is not None:
                    self._seated_at[sid] = event.elapsed
            elif etype is EventType.STUDENT_REJECTED:
                self._rejected += 1
            elif etype is EventType.STUDENT_CALLED:
                self._called += 1
                if sid is not None and sid in self._seated_at:
                    waited = max(0.0, event.elapsed - self._seated_at.pop(sid))
                    self._wait_count += 1
                    self._wait_total += waited
                    self._wait_max = max(self._wait_max, waited)
            elif etype is EventType.CONSULTATION_STARTED:
                self._consult_started += 1
                if sid is not None:
                    self._consult_started_at[sid] = event.elapsed
                if event.duration is not None:
                    self._planned_count += 1
                    self._planned_total += event.duration
            elif etype is EventType.CONSULTATION_COMPLETED:
                self._completed += 1
                begun = self._consult_started_at.pop(sid, None) if sid is not None else None
                if begun is not None:
                    self._consult_count += 1
                    self._consult_total += max(0.0, event.elapsed - begun)
            elif etype is EventType.CONSULTATION_INTERRUPTED:
                self._interrupted += 1
                if sid is not None:
                    self._consult_started_at.pop(sid, None)
            elif etype is EventType.FACULTY_SLEEPING:
                self._sleep_count += 1
            elif etype is EventType.FACULTY_AWAKENED:
                self._wake_count += 1
            elif etype is EventType.WORKER_ERROR:
                self._worker_error_messages.append(event.message)
            elif etype is EventType.SIMULATION_STOPPED:
                self._stopped_seen = True

            self._track_queue_locked(event)
            self._last_event = event
            self._last_processed_at = time.monotonic()

    def _advance_time_locked(self, event: SimulationEvent) -> None:
        """Credit the time since the previous event to the previous state."""
        last = self._last_event
        if last is None:
            self._first_elapsed = event.elapsed
            return
        dt = max(0.0, event.elapsed - last.elapsed)
        self._faculty_time[last.faculty_state] += dt
        self._queue_area += last.waiting_students * dt
        length = last.waiting_students
        self._queue_time_by_length[length] = self._queue_time_by_length.get(length, 0.0) + dt

    def _track_queue_locked(self, event: SimulationEvent) -> None:
        """Update max length, "all chairs full" count and occupancy history."""
        waiting = event.waiting_students
        self._capacity_seen = event.capacity
        self._max_queue = max(self._max_queue, waiting)
        is_full = waiting >= event.capacity
        if is_full and not self._was_full:
            self._chairs_full_times += 1       # counts each time it BECOMES full
        self._was_full = is_full
        if not self._queue_history or self._queue_history[-1][1] != waiting:
            self._queue_history.append((event.elapsed, waiting))

    # ------------------------------------------------------------------
    # Results
    # ------------------------------------------------------------------
    def get_summary(self, live: bool = True) -> Dict[str, Any]:
        """Return all statistics as a flat dictionary (safe to call any time).

        Args:
            live: While the simulation is still running, add the time since
                the last processed event to the current faculty state, so
                utilization and runtime keep growing between events. Ignored
                once ``SIMULATION_STOPPED`` has been processed.

        Keys (seconds unless noted; ``None`` = not enough data yet):

        * students, arrivals, seated, rejected, unresolved_arrivals
        * completed_consultations, interrupted_consultations,
          consultations_started
        * programming_cycles_started, programming_cycles_completed
        * faculty_busy_time, faculty_sleeping_time,
          faculty_awake_idle_time, faculty_idle_time,
          faculty_utilization (percent, 0..100),
          faculty_sleep_count, faculty_wake_count
        * max_queue_length, average_queue_length (time-weighted),
          times_chairs_full, queue_capacity, queue_time_by_length
        * average_wait_time, max_wait_time, students_still_waiting
        * average_consultation_duration, average_planned_consultation_duration
        * runtime, events_processed, simulation_finished, dropped_events,
          worker_errors (messages from the backend), analytics_errors (count),
          complete_event_history (False if started after the controller)
        """
        with self._lock:
            return self._build_summary_locked(live)

    def get_queue_history(self) -> List[Tuple[float, int]]:
        """Queue occupancy over time as ``(elapsed_seconds, waiting_count)``.

        A sample is stored only when the count changes. The newest
        ``max_history`` samples are kept.
        """
        with self._lock:
            return list(self._queue_history)

    def format_summary(self) -> str:
        """Human-readable multi-line text of :meth:`get_summary`."""
        s = self.get_summary()

        def num(value: Optional[float], unit: str = "s") -> str:
            return "n/a" if value is None else f"{value:.2f}{unit}"

        lines = [
            "=== Simulation statistics ===",
            f"Runtime:                 {num(s['runtime'])}"
            f"  (finished: {s['simulation_finished']})",
            f"Students:                {s['students']}",
            f"Arrival attempts:        {s['arrivals']}",
            f"  seated:                {s['seated']}",
            f"  rejected (chairs full):{s['rejected']}",
            f"Consultations completed: {s['completed_consultations']}",
            f"Consultations cut off:   {s['interrupted_consultations']}",
            f"Programming cycles:      {s['programming_cycles_started']} started, "
            f"{s['programming_cycles_completed']} completed",
            f"Faculty busy:            {num(s['faculty_busy_time'])}"
            f"  ({num(s['faculty_utilization'], '%')} utilization)",
            f"Faculty sleeping:        {num(s['faculty_sleeping_time'])}",
            f"Faculty awake, idle:     {num(s['faculty_awake_idle_time'])}",
            f"Queue: max {s['max_queue_length']} of {s['queue_capacity']}, "
            f"average {num(s['average_queue_length'], '')}, "
            f"chairs became full {s['times_chairs_full']}x",
            f"Wait before called:      avg {num(s['average_wait_time'])}, "
            f"max {num(s['max_wait_time'])}",
            f"Consultation length:     avg {num(s['average_consultation_duration'])}",
        ]
        if s["worker_errors"]:
            lines.append(f"WORKER ERRORS: {s['worker_errors']}")
        if s["analytics_errors"]:
            lines.append(f"ANALYTICS ERRORS: {s['analytics_errors']}")
        return "\n".join(lines)

    # ------------------------------------------------------------------
    # Internals
    # ------------------------------------------------------------------
    def _reset_locked(self) -> None:
        """Set every number to its starting value (caller holds the lock)."""
        self._events_seen: int = 0
        self._first_elapsed: float = 0.0
        self._last_event: Optional[SimulationEvent] = None
        self._last_processed_at: float = 0.0     # time.monotonic() of last event
        self._stopped_seen: bool = False
        self._seen_students: Set[int] = set()

        self._programming_started: int = 0
        self._arrivals: int = 0
        self._seated: int = 0
        self._rejected: int = 0
        self._called: int = 0
        self._consult_started: int = 0
        self._completed: int = 0
        self._interrupted: int = 0
        self._sleep_count: int = 0
        self._wake_count: int = 0
        self._worker_error_messages: List[str] = []

        self._faculty_time: Dict[FacultyState, float] = {s: 0.0 for s in FacultyState}
        self._queue_area: float = 0.0
        self._queue_time_by_length: Dict[int, float] = {}
        self._max_queue: int = 0
        self._chairs_full_times: int = 0
        self._was_full: bool = False
        self._capacity_seen: Optional[int] = self._configured_capacity
        self._queue_history: Deque[Tuple[float, int]] = deque(maxlen=self._max_history)

        self._seated_at: Dict[int, float] = {}
        self._consult_started_at: Dict[int, float] = {}
        self._wait_count: int = 0
        self._wait_total: float = 0.0
        self._wait_max: float = 0.0
        self._consult_count: int = 0
        self._consult_total: float = 0.0
        self._planned_count: int = 0
        self._planned_total: float = 0.0

    def _build_summary_locked(self, live: bool) -> Dict[str, Any]:
        """Assemble the summary dict (caller holds the lock)."""
        last = self._last_event
        times = dict(self._faculty_time)
        area = self._queue_area
        runtime = 0.0
        if last is not None:
            extra = 0.0
            if live and not self._stopped_seen:
                extra = max(0.0, time.monotonic() - self._last_processed_at)
            times[last.faculty_state] += extra
            area += last.waiting_students * extra
            runtime = max(0.0, last.elapsed - self._first_elapsed) + extra

        busy = times[FacultyState.CONSULTING]
        sleeping = times[FacultyState.SLEEPING]
        awake_idle = times[FacultyState.AWAKE]
        utilization = 100.0 * busy / runtime if runtime > 0 else 0.0
        utilization = min(100.0, max(0.0, utilization))   # guard float rounding

        students = (
            self._configured_students
            if self._configured_students is not None
            else len(self._seen_students)
        )
        dropped = self._subscription.dropped if self._subscription is not None else 0

        return {
            "students": students,
            "arrivals": self._arrivals,
            "seated": self._seated,
            "rejected": self._rejected,
            # Arrivals that ended neither seated nor rejected (cut by shutdown).
            "unresolved_arrivals": self._arrivals - self._seated - self._rejected,
            "completed_consultations": self._completed,
            "interrupted_consultations": self._interrupted,
            "consultations_started": self._consult_started,
            "programming_cycles_started": self._programming_started,
            # A programming period is complete when the student arrives.
            "programming_cycles_completed": self._arrivals,
            "faculty_busy_time": busy,
            "faculty_sleeping_time": sleeping,
            "faculty_awake_idle_time": awake_idle,
            "faculty_idle_time": sleeping + awake_idle,
            "faculty_utilization": utilization,
            "faculty_sleep_count": self._sleep_count,
            "faculty_wake_count": self._wake_count,
            "max_queue_length": self._max_queue,
            "average_queue_length": (area / runtime) if runtime > 0 else None,
            "times_chairs_full": self._chairs_full_times,
            "queue_capacity": self._capacity_seen,
            "queue_time_by_length": dict(self._queue_time_by_length),
            "average_wait_time": (
                self._wait_total / self._wait_count if self._wait_count else None
            ),
            "max_wait_time": self._wait_max if self._wait_count else None,
            "students_still_waiting": len(self._seated_at),
            "average_consultation_duration": (
                self._consult_total / self._consult_count if self._consult_count else None
            ),
            "average_planned_consultation_duration": (
                self._planned_total / self._planned_count if self._planned_count else None
            ),
            "runtime": runtime,
            "events_processed": self._events_seen,
            "simulation_finished": self._stopped_seen,
            "dropped_events": dropped,
            "worker_errors": list(self._worker_error_messages),
            "analytics_errors": len(self._errors),
            "complete_event_history": not self._started_late,
        }

    def _run(self) -> None:
        """Worker thread: block on the subscription, process, repeat."""
        subscription = self._subscription
        assert subscription is not None
        try:
            while True:
                try:
                    event = subscription.get(timeout=self._poll_interval)
                except queue.Empty:
                    if self._stop_requested.is_set():
                        break                  # asked to stop and nothing is left
                    continue
                try:
                    self.process_event(event)
                except Exception as exc:       # noqa: BLE001 - make errors observable
                    with self._lock:
                        self._errors.append(exc)
                if event.event_type is EventType.SIMULATION_STOPPED:
                    break
        finally:
            self._finished.set()               # never leave waiters hanging


# ======================================================================
# Self-tests  (run: python statistics.py --selftest)
# ======================================================================
def _approx(a: Optional[float], b: float, tol: float = 1e-9) -> bool:
    return a is not None and abs(a - b) <= tol


def _make_event(
    sequence: int,
    elapsed: float,
    event_type: EventType,
    *,
    student: Optional[int] = None,
    waiting: int = 0,
    faculty: FacultyState = FacultyState.AWAKE,
    capacity: int = 3,
    duration: Optional[float] = None,
    helped: Optional[int] = None,
) -> SimulationEvent:
    """Build an event by hand (values chosen by the test)."""
    return SimulationEvent(
        sequence=sequence,
        timestamp=1000.0 + elapsed,
        elapsed=elapsed,
        event_type=event_type,
        actor="test",
        message=event_type.value,
        waiting_students=waiting,
        faculty_state=faculty,
        queue_snapshot=tuple(range(waiting)),
        capacity=capacity,
        student_id=student,
        being_helped=helped,
        duration=duration,
    )


def _scripted_events() -> List[SimulationEvent]:
    """A hand-made run with known answers (capacity 3, 5 students, 4.0 s)."""
    A, S, C, X = (
        FacultyState.AWAKE,
        FacultyState.SLEEPING,
        FacultyState.CONSULTING,
        FacultyState.STOPPED,
    )
    T = EventType
    rows: List[Tuple[Any, ...]] = [
        # elapsed, type, student, waiting, faculty, extra keyword arguments
        (0.0, T.SIMULATION_STARTED, None, 0, A, {}),
        (0.0, T.STUDENT_PROGRAMMING, 0, 0, A, {}),
        (0.0, T.STUDENT_PROGRAMMING, 1, 0, A, {}),
        (0.0, T.STUDENT_PROGRAMMING, 2, 0, A, {}),
        (0.0, T.STUDENT_PROGRAMMING, 3, 0, A, {}),
        (0.0, T.STUDENT_PROGRAMMING, 4, 0, A, {}),
        (0.0, T.FACULTY_SLEEPING, None, 0, S, {}),
        (1.0, T.STUDENT_ARRIVED, 0, 0, S, {}),
        (1.0, T.STUDENT_SEATED, 0, 1, S, {}),
        (1.1, T.FACULTY_AWAKENED, 0, 0, A, {}),
        (1.2, T.STUDENT_CALLED, 0, 0, A, {"helped": 0}),
        (1.2, T.CONSULTATION_STARTED, 0, 0, C, {"helped": 0, "duration": 2.0}),
        (2.0, T.STUDENT_ARRIVED, 1, 0, C, {}),
        (2.0, T.STUDENT_SEATED, 1, 1, C, {}),
        (2.5, T.STUDENT_ARRIVED, 2, 1, C, {}),
        (2.5, T.STUDENT_SEATED, 2, 2, C, {}),
        (2.8, T.STUDENT_ARRIVED, 3, 2, C, {}),
        (2.8, T.STUDENT_SEATED, 3, 3, C, {}),
        (3.0, T.STUDENT_ARRIVED, 4, 3, C, {}),
        (3.0, T.STUDENT_REJECTED, 4, 3, C, {}),
        (3.2, T.CONSULTATION_COMPLETED, 0, 3, A, {}),
        (3.2, T.STUDENT_CALLED, 1, 2, A, {"helped": 1}),
        (3.2, T.CONSULTATION_STARTED, 1, 2, C, {"helped": 1, "duration": 1.0}),
        (4.0, T.CONSULTATION_INTERRUPTED, 1, 2, A, {}),
        (4.0, T.SIMULATION_STOPPED, None, 2, X, {}),
    ]
    return [
        _make_event(i, el, et, student=st, waiting=w, faculty=fs, **extra)
        for i, (el, et, st, w, fs, extra) in enumerate(rows, start=1)
    ]


def test_scripted_scenario() -> None:
    """Exact answers for a hand-made event stream (tests 3, 4, 5, 6, 7)."""
    stats = SimulationStatistics(num_students=5, capacity=3)
    for event in _scripted_events():
        stats.process_event(event)
    s = stats.get_summary()

    assert s["students"] == 5
    assert s["arrivals"] == 5 and s["seated"] == 4 and s["rejected"] == 1
    assert s["unresolved_arrivals"] == 0
    assert s["completed_consultations"] == 1 and s["interrupted_consultations"] == 1
    assert s["consultations_started"] == 2
    assert s["programming_cycles_started"] == 5
    assert s["simulation_finished"] is True and s["events_processed"] == 25
    # Waiting before being called: student 0 waited 0.2 s, student 1 waited 1.2 s.
    assert _approx(s["average_wait_time"], 0.7), s["average_wait_time"]
    assert _approx(s["max_wait_time"], 1.2)
    assert s["students_still_waiting"] == 2             # students 2 and 3
    # Consultation of student 0: 1.2 -> 3.2.
    assert _approx(s["average_consultation_duration"], 2.0)
    assert _approx(s["average_planned_consultation_duration"], 1.5)
    # Faculty: slept 1.1 s, consulted 2.8 s, awake-idle 0.1 s, runtime 4.0 s.
    assert _approx(s["runtime"], 4.0)
    assert _approx(s["faculty_busy_time"], 2.8)
    assert _approx(s["faculty_sleeping_time"], 1.1)
    assert _approx(s["faculty_awake_idle_time"], 0.1)
    assert _approx(s["faculty_utilization"], 70.0, 1e-7)
    assert 0.0 <= s["faculty_utilization"] <= 100.0
    assert s["faculty_sleep_count"] == 1 and s["faculty_wake_count"] == 1
    # Queue.
    assert s["max_queue_length"] == 3 <= s["queue_capacity"]
    assert _approx(s["average_queue_length"], 1.0)
    assert s["times_chairs_full"] == 1
    history = stats.get_queue_history()
    assert history[0] == (0.0, 0) and history[-1] == (3.2, 2)
    assert max(w for _, w in history) == 3

    stats.reset()
    cleared = stats.get_summary()
    assert cleared["events_processed"] == 0 and cleared["arrivals"] == 0
    assert cleared["average_wait_time"] is None and stats.get_queue_history() == []


def test_process_event_is_thread_safe() -> None:
    """Four threads feed events at once; no update may be lost."""
    stats = SimulationStatistics(num_students=4, capacity=3)

    def feed(student: int) -> None:
        for i in range(500):
            stats.process_event(
                _make_event(i, 0.0, EventType.STUDENT_ARRIVED, student=student)
            )

    threads = [threading.Thread(target=feed, args=(n,)) for n in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=10)
        assert not t.is_alive()
    s = stats.get_summary()
    assert s["arrivals"] == 2000 and s["events_processed"] == 2000


def test_worker_errors_are_observable() -> None:
    """If processing fails, the error is stored and the thread still ends."""
    controller = SimulationController(SimulationConfig.fast(num_students=2))
    stats = SimulationStatistics(controller)

    def boom(event: SimulationEvent) -> None:
        raise ValueError("boom")

    stats.process_event = boom                           # type: ignore[method-assign]
    stats.start()
    controller.start()
    threading.Event().wait(0.3)
    assert controller.stop() is True
    assert stats.wait_until_finished(5.0), "worker did not finish after a failure"
    assert stats.stop() is True
    assert stats.errors and isinstance(stats.errors[0], ValueError)


def test_live_run_stats_and_logger() -> None:
    """Real simulation: statistics and logger receive the same events,
    independently, and everything shuts down cleanly (tests 1, 2, 8, 9)."""
    import csv
    import json
    import os
    import tempfile

    from logger import SimulationLogger

    config = SimulationConfig(
        programming_interval=(0.02, 0.08),
        consultation_interval=(0.03, 0.08),
        random_seed=7,
    )
    controller = SimulationController(config)
    stats = SimulationStatistics(controller)
    witness = controller.subscribe("witness")            # raw copy for comparison

    with tempfile.TemporaryDirectory() as tmp:
        base = os.path.join(tmp, "run")
        log = SimulationLogger(controller, base, fmt="both")
        stats.start()
        log.start()
        controller.start()
        threading.Event().wait(1.5)

        mid = stats.get_summary()                        # works while running
        assert mid["simulation_finished"] is False and mid["events_processed"] > 0
        assert 0.0 <= mid["faculty_utilization"] <= 100.0

        assert controller.stop() is True
        assert stats.wait_until_finished(5.0) and log.wait_until_finished(5.0)
        s = stats.get_summary()
        assert stats.stop() is True and log.stop() is True

        raw = witness.drain()
        total = len(raw)
        assert total > 0
        assert stats.events_processed == total == log.events_logged
        with open(base + ".csv", newline="", encoding="utf-8") as f:
            rows = list(csv.DictReader(f))
        with open(base + ".jsonl", encoding="utf-8") as f:
            records = [json.loads(line) for line in f]
        assert len(rows) == total == len(records)
        assert records[0]["event_type"] == "simulation_started"
        assert records[-1]["event_type"] == "simulation_stopped"
        assert [r["sequence"] for r in records] == list(range(1, total + 1))

    def count(kind: EventType) -> int:
        return sum(1 for e in raw if e.event_type is kind)

    assert s["simulation_finished"] is True
    assert s["rejected"] == count(EventType.STUDENT_REJECTED)
    assert s["arrivals"] == count(EventType.STUDENT_ARRIVED)
    assert s["seated"] == count(EventType.STUDENT_SEATED)
    assert s["completed_consultations"] == controller.completed_consultations
    assert s["completed_consultations"] == count(EventType.CONSULTATION_COMPLETED)
    assert s["interrupted_consultations"] == controller.interrupted_consultations
    assert 0 <= s["unresolved_arrivals"] <= config.num_students
    assert 0.0 <= s["faculty_utilization"] <= 100.0
    assert s["max_queue_length"] <= config.waiting_chairs
    assert max(w for _, w in stats.get_queue_history()) <= config.waiting_chairs
    assert s["average_wait_time"] is None or 0.0 <= s["average_wait_time"] <= s["max_wait_time"]
    assert s["worker_errors"] == [] and not controller.errors
    assert not stats.errors and not log.errors
    assert not stats.is_running and not log.is_running
    assert controller.alive_workers() == 0


ALL_TESTS: List[Callable[[], None]] = [
    test_scripted_scenario,
    test_process_event_is_thread_safe,
    test_worker_errors_are_observable,
    test_live_run_stats_and_logger,
]


# ======================================================================
# Command-line demo / self-tests
# ======================================================================
def main(argv: Optional[List[str]] = None) -> int:
    """``python statistics.py --selftest`` or a short console demo."""
    parser = argparse.ArgumentParser(description="Statistics demo / self-tests")
    parser.add_argument("--selftest", action="store_true", help="run the self-tests")
    parser.add_argument("--duration", type=float, default=5.0, help="seconds to run")
    parser.add_argument("--students", type=int, default=8)
    parser.add_argument("--fast", action="store_true", help="short intervals")
    parser.add_argument("--seed", type=int, default=None)
    parser.add_argument("--no-log", action="store_true", help="do not write log files")
    parser.add_argument("--log-path", default=None, help="log base path (no extension)")
    args = parser.parse_args(argv)

    if args.selftest:
        for test in ALL_TESTS:
            test()
            print(f"PASS: {test.__name__}")
        return 0

    from logger import SimulationLogger

    base = SimulationConfig.fast if args.fast else SimulationConfig
    controller = SimulationController(base(num_students=args.students, random_seed=args.seed))
    stats = SimulationStatistics(controller)
    log = None if args.no_log else SimulationLogger(controller, args.log_path, fmt="both")

    stats.start()                       # subscribe BEFORE controller.start()
    if log is not None:
        log.start()
    controller.start()
    try:
        controller.wait_until_stopped(args.duration)   # sleeps; no busy waiting
    except KeyboardInterrupt:
        print("\nInterrupted: stopping ...")
    finally:
        clean = controller.stop()
    stats.wait_until_finished(5.0)
    print(stats.format_summary())
    stats.stop()
    if log is not None:
        log.wait_until_finished(5.0)
        log.stop()
        print("Log files:", ", ".join(str(p) for p in log.paths))
    ok = clean and not controller.errors and not stats.errors
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())

