from __future__ import annotations

import math
import queue
import random
import threading
import time
import traceback
from dataclasses import dataclass
from enum import Enum
from typing import Callable, Dict, Iterator, List, Optional, Tuple

from synchronization import (
    DEFAULT_CAPACITY,
    AdmitResult,
    OfficeSnapshot,
    OfficeState,
)

__all__ = [
    "EventBus",
    "EventType",
    "FacultyState",
    "FacultyWorker",
    "SimulationConfig",
    "SimulationController",
    "SimulationEvent",
    "SimulationStatus",
    "StudentWorker",
    "Subscription",
    "WorkerError",
    "format_event",
]

Interval = Tuple[float, float]

# Safety net for the two ordering handshakes below. They are normally released
# within microseconds (and always released on shutdown); this only prevents a
# permanent hang if a worker thread ever died at an unlucky moment.
_HANDSHAKE_TIMEOUT: float = 2.0


# ======================================================================
# Configuration
# ======================================================================
def _validate_interval(name: str, value: Interval) -> None:
    """Raise ``ValueError`` unless ``value`` is a sane ``(min, max)`` pair."""
    if len(value) != 2:
        raise ValueError(f"{name} must be a (min, max) pair")
    low, high = value
    if not (math.isfinite(low) and math.isfinite(high)):
        raise ValueError(f"{name} must contain finite numbers")
    if low < 0 or high <= 0 or low > high:
        raise ValueError(f"{name} must satisfy 0 <= min <= max and max > 0")


@dataclass(frozen=True)
class SimulationConfig:
    """Settings for one simulation run (all times are in seconds).

    ``waiting_chairs`` defaults to ``synchronization.DEFAULT_CAPACITY`` so the
    simulation and the office always agree. The controller passes this value
    to ``OfficeState``, which is the single source of truth for capacity.
    """

    num_students: int = 8
    waiting_chairs: int = DEFAULT_CAPACITY
    programming_interval: Interval = (3.0, 7.0)
    consultation_interval: Interval = (2.0, 5.0)
    random_seed: Optional[int] = None      # set for reproducible durations
    join_timeout: float = 5.0              # max seconds stop() waits for threads

    def __post_init__(self) -> None:
        if self.num_students < 1:
            raise ValueError("num_students must be >= 1")
        if self.waiting_chairs < 1:
            raise ValueError("waiting_chairs must be >= 1")
        _validate_interval("programming_interval", self.programming_interval)
        _validate_interval("consultation_interval", self.consultation_interval)
        if not (math.isfinite(self.join_timeout) and self.join_timeout > 0):
            raise ValueError("join_timeout must be a positive number")

    @classmethod
    def fast(cls, **overrides: object) -> "SimulationConfig":
        """Short intervals for tests and demos; any field can be overridden."""
        values: Dict[str, object] = {
            "programming_interval": (0.2, 0.6),
            "consultation_interval": (0.2, 0.5),
        }
        values.update(overrides)
        return cls(**values)  # type: ignore[arg-type]


# ======================================================================
# Events
# ======================================================================
class EventType(Enum):
    """Every kind of event the simulation publishes."""

    SIMULATION_STARTED = "simulation_started"
    STUDENT_PROGRAMMING = "student_programming"
    STUDENT_ARRIVED = "student_arrived"
    STUDENT_SEATED = "student_seated"
    STUDENT_REJECTED = "student_rejected"
    FACULTY_AWAKENED = "faculty_awakened"
    FACULTY_SLEEPING = "faculty_sleeping"
    STUDENT_CALLED = "student_called"
    CONSULTATION_STARTED = "consultation_started"
    CONSULTATION_COMPLETED = "consultation_completed"
    CONSULTATION_INTERRUPTED = "consultation_interrupted"
    WORKER_ERROR = "worker_error"              # extra: a worker thread crashed
    SIMULATION_STOPPED = "simulation_stopped"


class FacultyState(Enum):
    """Faculty state as announced by the faculty's own events."""

    SLEEPING = "sleeping"
    AWAKE = "awake"            # awake, not consulting (checking / calling)
    CONSULTING = "consulting"
    STOPPED = "stopped"


@dataclass(frozen=True)
class SimulationEvent:
    """One immutable event record (safe to share between threads)."""

    sequence: int                      # 1, 2, 3 ... strictly increasing
    timestamp: float                   # wall clock (time.time())
    elapsed: float                     # seconds since start (monotonic clock)
    event_type: EventType
    actor: str                         # "system", "faculty" or "student-<id>"
    message: str                       # human-readable text
    waiting_students: int              # chairs in use when the event was made
    faculty_state: FacultyState
    queue_snapshot: Tuple[int, ...]    # waiting student IDs, FIFO (head first)
    capacity: int                      # number of waiting chairs
    student_id: Optional[int] = None   # student concerned, if any
    being_helped: Optional[int] = None  # student currently with faculty
    duration: Optional[float] = None   # planned seconds (programming/consult)

    def to_dict(self) -> Dict[str, object]:
        """Plain-Python dict (enums as strings) for logging, JSON or CSV."""
        return {
            "sequence": self.sequence,
            "timestamp": self.timestamp,
            "elapsed": self.elapsed,
            "event_type": self.event_type.value,
            "actor": self.actor,
            "student_id": self.student_id,
            "message": self.message,
            "waiting_students": self.waiting_students,
            "faculty_state": self.faculty_state.value,
            "queue_snapshot": list(self.queue_snapshot),
            "being_helped": self.being_helped,
            "capacity": self.capacity,
            "duration": self.duration,
        }


def format_event(event: SimulationEvent) -> str:
    """One-line text rendering of an event (handy for consoles and logs)."""
    queue_text = str(list(event.queue_snapshot))
    return (
        f"[{event.elapsed:7.2f}s] #{event.sequence:04d} "
        f"{event.event_type.value:<24} queue={queue_text:<12} "
        f"faculty={event.faculty_state.value:<10} {event.message}"
    )


# ======================================================================
# Event broadcasting (one private queue per subscriber)
# ======================================================================
class Subscription:
    """A subscriber's private event queue.

    Create one with ``controller.subscribe()`` / ``EventBus.subscribe()``.
    Each subscription has its OWN ``queue.Queue``, so consuming from one never
    removes events from another.
    """

    def __init__(self, bus: "EventBus", name: str, maxsize: int) -> None:
        self.name: str = name
        self._bus: EventBus = bus
        self._queue: "queue.Queue[SimulationEvent]" = queue.Queue(maxsize=maxsize)
        self._dropped: int = 0      # only changed by the bus, under its lock

    def get(self, timeout: Optional[float] = None) -> SimulationEvent:
        """Block until an event arrives.

        Raises:
            queue.Empty: If ``timeout`` seconds pass without an event.
        """
        return self._queue.get(timeout=timeout)

    def get_nowait(self) -> SimulationEvent:
        """Return an event immediately or raise ``queue.Empty``."""
        return self._queue.get_nowait()

    def drain(self) -> List[SimulationEvent]:
        """Return every event queued right now, without blocking (GUI polling)."""
        events: List[SimulationEvent] = []
        while True:
            try:
                events.append(self._queue.get_nowait())
            except queue.Empty:
                return events

    def close(self) -> None:
        """Stop receiving events. Safe to call more than once."""
        self._bus.unsubscribe(self)

    @property
    def dropped(self) -> int:
        """Events discarded because a bounded queue (``maxsize > 0``) was full."""
        return self._dropped

    def __iter__(self) -> Iterator[SimulationEvent]:
        """Yield events (blocking) until ``SIMULATION_STOPPED`` has been yielded."""
        while True:
            event = self.get()
            yield event
            if event.event_type is EventType.SIMULATION_STOPPED:
                return

    def _offer(self, event: SimulationEvent) -> None:
        """Called by the bus only. Never blocks: a full queue drops the event."""
        try:
            self._queue.put_nowait(event)
        except queue.Full:
            self._dropped += 1


class EventBus:
    """Thread-safe broadcaster: every published event goes to every subscriber.

    ``publish`` never blocks. Subscriber queues are unbounded by default so
    statistics never lose events; a GUI that must stay bounded can ask for
    ``maxsize`` (new events are then dropped and counted when it is full).
    """

    def __init__(self) -> None:
        self._lock: threading.Lock = threading.Lock()   # guards the list below
        self._subscribers: List[Subscription] = []
        self._closed: bool = False

    def subscribe(self, name: str = "", maxsize: int = 0) -> Subscription:
        """Register a new consumer with its own queue.

        Subscribe BEFORE the simulation starts to receive every event; a late
        subscriber only gets events published after it subscribed.

        Raises:
            RuntimeError: If the bus is already closed (simulation finished).
        """
        with self._lock:
            if self._closed:
                raise RuntimeError("EventBus is closed (the simulation has stopped)")
            label = name or f"subscriber-{len(self._subscribers) + 1}"
            subscription = Subscription(self, label, maxsize)
            self._subscribers.append(subscription)
            return subscription

    def unsubscribe(self, subscription: Subscription) -> None:
        """Remove a consumer (no error if it is already removed)."""
        with self._lock:
            if subscription in self._subscribers:
                self._subscribers.remove(subscription)

    def publish(self, event: SimulationEvent) -> None:
        """Deliver ``event`` to every subscriber. Ignored once the bus is closed."""
        with self._lock:
            if self._closed:
                return
            for subscription in self._subscribers:
                subscription._offer(event)              # non-blocking

    def close(self) -> None:
        """Stop accepting events (called after ``SIMULATION_STOPPED``)."""
        with self._lock:
            self._closed = True

    @property
    def closed(self) -> bool:
        """``True`` once the bus no longer accepts events."""
        with self._lock:
            return self._closed


class _EventEmitter:
    """Builds events and publishes them in one global order.

    One lock makes "number the event, snapshot the office, publish" a single
    step, so sequence numbers, snapshots and delivery order always agree.
    Lock order is emitter lock -> office mutex (inside ``snapshot``) -> bus
    lock. ``OfficeState`` never calls back into this class, so no cycle exists,
    and nothing here ever blocks on a semaphore or sleeps.
    """

    def __init__(self, office: OfficeState, bus: EventBus) -> None:
        self._office: OfficeState = office
        self._bus: EventBus = bus
        self._lock: threading.Lock = threading.Lock()
        self._sequence: int = 0
        self._faculty_state: FacultyState = FacultyState.AWAKE
        self._start_time: float = time.monotonic()

    def mark_start(self) -> None:
        """Reset the ``elapsed`` clock to zero (called by ``start()``)."""
        with self._lock:
            self._start_time = time.monotonic()

    def emit(
        self,
        event_type: EventType,
        actor: str,
        message: str,
        *,
        student_id: Optional[int] = None,
        faculty_state: Optional[FacultyState] = None,
        duration: Optional[float] = None,
    ) -> SimulationEvent:
        """Create, number and publish one event.

        ``faculty_state`` is passed only by the faculty's own events (and the
        final stop event); every other event reuses the last announced state.
        """
        with self._lock:
            if faculty_state is not None:
                self._faculty_state = faculty_state
            snap: OfficeSnapshot = self._office.snapshot()   # brief office mutex
            self._sequence += 1
            event = SimulationEvent(
                sequence=self._sequence,
                timestamp=time.time(),
                elapsed=time.monotonic() - self._start_time,
                event_type=event_type,
                actor=actor,
                message=message,
                waiting_students=snap.occupied,
                faculty_state=self._faculty_state,
                queue_snapshot=snap.waiting,
                capacity=snap.capacity,
                student_id=student_id,
                being_helped=snap.being_helped,
                duration=duration,
            )
            self._bus.publish(event)
            return event


# ======================================================================
# Shared context and worker base class
# ======================================================================
@dataclass(frozen=True)
class WorkerError:
    """A worker-thread exception, kept so other modules can inspect it."""

    thread_name: str
    exception: BaseException
    traceback_text: str
    timestamp: float


class SimulationContext:
    """Everything the worker threads share (created by the controller).

    Besides the office and the emitter it holds two small "handshake" Events
    per student. They exist only to keep EVENT ORDER causal, because
    ``OfficeState`` cannot publish events itself:

    * ``seated_announced[i]``: set by student ``i`` after publishing its
      "seated" event. The faculty waits for it before publishing "called",
      so "called" can never appear before "seated".
    * ``outcome_announced[i]``: set by the faculty after publishing the
      consultation outcome. Student ``i`` waits for it before publishing
      "programming", so "programming" never appears before "completed".

    They do NOT replace or bypass any office synchronization.
    """

    def __init__(
        self,
        config: SimulationConfig,
        office: OfficeState,
        emitter: _EventEmitter,
        report_error: Callable[[str, BaseException, Optional[int]], None],
    ) -> None:
        self.config: SimulationConfig = config
        self.office: OfficeState = office
        self.emitter: _EventEmitter = emitter
        self.report_error = report_error
        self.seated_announced: List[threading.Event] = [
            threading.Event() for _ in range(config.num_students)
        ]
        self.outcome_announced: List[threading.Event] = [
            threading.Event() for _ in range(config.num_students)
        ]

    def release_handshakes(self) -> None:
        """Wake any thread waiting on a handshake (used during shutdown)."""
        for gate in self.seated_announced + self.outcome_announced:
            gate.set()


def _wait_for_handshake(gate: threading.Event) -> None:
    """Wait (no busy loop) for a handshake; the timeout is only a safety net."""
    gate.wait(timeout=_HANDSHAKE_TIMEOUT)


class _Worker(threading.Thread):
    """Base class: runs ``_main`` and turns any exception into an observable error."""

    def __init__(self, context: SimulationContext, name: str) -> None:
        # daemon=True is a last-resort safety net so a forgotten stop() can
        # never keep the interpreter alive. Normal shutdown always joins.
        super().__init__(name=name, daemon=True)
        self._ctx: SimulationContext = context

    def run(self) -> None:
        try:
            self._main()
        except Exception as exc:                        # noqa: BLE001
            self._ctx.report_error(
                self.name, exc, getattr(self, "student_id", None)
            )

    def _main(self) -> None:
        raise NotImplementedError


# ======================================================================
# Student
# ======================================================================
class StudentWorker(_Worker):
    """One student thread: program, visit faculty, wait, repeat until shutdown."""

    def __init__(self, context: SimulationContext, student_id: int) -> None:
        super().__init__(context, f"student-{student_id}")
        self.student_id: int = student_id
        self._actor: str = f"student-{student_id}"
        seed = context.config.random_seed
        # A private RNG per thread: no shared random state between threads.
        self._rng: random.Random = random.Random(
            None if seed is None else f"{seed}:student:{student_id}"
        )

    def _emit(
        self,
        event_type: EventType,
        message: str,
        duration: Optional[float] = None,
    ) -> None:
        self._ctx.emitter.emit(
            event_type,
            self._actor,
            message,
            student_id=self.student_id,
            duration=duration,
        )

    def _main(self) -> None:
        ctx = self._ctx
        office = ctx.office
        sid = self.student_id
        low, high = ctx.config.programming_interval

        while not office.is_shutting_down:
            # ---- 1. Programming (interrupted at once by shutdown) --------
            duration = self._rng.uniform(low, high)
            self._emit(
                EventType.STUDENT_PROGRAMMING,
                f"Student {sid} is programming for {duration:.1f}s",
                duration,
            )
            if not office.interruptible_sleep(duration):
                return                                  # shutdown

            # ---- 2. Arrive and try to take a waiting chair ---------------
            ctx.seated_announced[sid].clear()           # reset for this visit
            self._emit(EventType.STUDENT_ARRIVED, f"Student {sid} arrives at the office")
            result = office.try_admit(sid)              # atomic check + insert
            if result is AdmitResult.SHUTDOWN:
                return
            if result is AdmitResult.FULL:
                self._emit(
                    EventType.STUDENT_REJECTED,
                    f"Student {sid} finds no free chair and returns to programming",
                )
                continue                                # back to step 1

            # ---- 3. Seated: announce, then sleep until faculty calls -----
            try:
                self._emit(EventType.STUDENT_SEATED, f"Student {sid} sits and waits")
            finally:
                ctx.seated_announced[sid].set()         # let faculty publish "called"
            if not office.wait_for_turn(sid):           # no mutex held while blocked
                return                                  # False = shutdown

            # ---- 4. Being helped: wait until the consultation is over ----
            if not office.wait_for_consultation_end(sid):
                return                                  # interrupted by shutdown
            # Completed. Wait until faculty has published the outcome event so
            # "programming" is never published before "completed".
            _wait_for_handshake(ctx.outcome_announced[sid])
            # Loop: the next iteration announces programming again.


# ======================================================================
# Faculty
# ======================================================================
class FacultyWorker(_Worker):
    """The single faculty thread: sleep, wake, serve in FIFO order, repeat."""

    ACTOR: str = "faculty"

    def __init__(self, context: SimulationContext) -> None:
        super().__init__(context, "faculty")
        seed = context.config.random_seed
        self._rng: random.Random = random.Random(
            None if seed is None else f"{seed}:faculty"
        )

    def _emit(
        self,
        event_type: EventType,
        message: str,
        faculty_state: FacultyState,
        student_id: Optional[int] = None,
        duration: Optional[float] = None,
    ) -> None:
        self._ctx.emitter.emit(
            event_type,
            self.ACTOR,
            message,
            student_id=student_id,
            faculty_state=faculty_state,
            duration=duration,
        )

    def _announce_sleep_if_idle(self) -> bool:
        """Publish "sleeping" if the office is idle. Returns True if published.

        ``OfficeState.faculty_wait_for_student`` hides its own sleep decision,
        so this uses a snapshot. In the rare race where a student sits down
        right after the snapshot, the faculty "sleeps" for microseconds and
        the "awakened" event follows immediately; the stream stays consistent.
        """
        snap = self._ctx.office.snapshot()
        if snap.waiting or snap.being_helped is not None or snap.shutting_down:
            return False
        self._emit(
            EventType.FACULTY_SLEEPING,
            "Faculty falls asleep: no students are waiting",
            FacultyState.SLEEPING,
        )
        return True

    def _main(self) -> None:
        ctx = self._ctx
        office = ctx.office

        while not office.is_shutting_down:
            announced_sleep = self._announce_sleep_if_idle()

            # Sleeps here (no mutex held) until a student is seated; returns
            # the head of the FIFO queue, or None when shutting down.
            sid = office.faculty_wait_for_student()
            if sid is None:
                return

            # Make sure the student's own "seated" event is published first.
            _wait_for_handshake(ctx.seated_announced[sid])
            if announced_sleep:
                self._emit(
                    EventType.FACULTY_AWAKENED,
                    f"Faculty is woken up by student {sid}",
                    FacultyState.AWAKE,
                    student_id=sid,
                )

            ctx.outcome_announced[sid].clear()          # reset for this consultation
            if not self._serve(sid):
                return                                  # interrupted by shutdown

    def _serve(self, sid: int) -> bool:
        """Run one consultation. Returns True if it completed, False if interrupted."""
        ctx = self._ctx
        office = ctx.office
        low, high = ctx.config.consultation_interval
        duration = self._rng.uniform(low, high)

        self._emit(
            EventType.STUDENT_CALLED,
            f"Faculty calls student {sid}",
            FacultyState.AWAKE,
            student_id=sid,
        )
        office.signal_student(sid)                      # wakes exactly this student
        self._emit(
            EventType.CONSULTATION_STARTED,
            f"Consultation with student {sid} starts ({duration:.1f}s planned)",
            FacultyState.CONSULTING,
            student_id=sid,
            duration=duration,
        )

        # The True/False result is deliberately ignored: the office decides the
        # outcome inside finish_consultation (see the "Race rule" in
        # synchronization.py), not the sleep.
        office.interruptible_sleep(duration)

        # finish_consultation() returns None, so learn who won the race from the
        # counter. This thread is the ONLY caller of finish_consultation, hence
        # the only one that can raise the completed counter: the comparison is
        # exact.
        completed_before = office.completed_consultations
        office.finish_consultation(sid)
        completed = office.completed_consultations == completed_before + 1

        try:
            if completed:
                self._emit(
                    EventType.CONSULTATION_COMPLETED,
                    f"Consultation with student {sid} completed",
                    FacultyState.AWAKE,
                    student_id=sid,
                )
            else:
                self._emit(
                    EventType.CONSULTATION_INTERRUPTED,
                    f"Consultation with student {sid} interrupted by shutdown",
                    FacultyState.AWAKE,
                    student_id=sid,
                )
        finally:
            ctx.outcome_announced[sid].set()            # now the student may continue
        return completed


# ======================================================================
# Controller
# ======================================================================
class SimulationStatus(Enum):
    """Lifecycle of a :class:`SimulationController`."""

    CREATED = "created"
    RUNNING = "running"
    STOPPING = "stopping"
    STOPPED = "stopped"


class SimulationController:
    """Creates, starts, stops and inspects one simulation run.

    A controller is single-use: after ``stop()`` create a new one.
    """

    def __init__(self, config: Optional[SimulationConfig] = None) -> None:
        self._config: SimulationConfig = config or SimulationConfig()
        # The one and only office: the queue and all primitives live inside it.
        self._office: OfficeState = OfficeState(
            num_students=self._config.num_students,
            capacity=self._config.waiting_chairs,
        )
        self._bus: EventBus = EventBus()
        self._emitter: _EventEmitter = _EventEmitter(self._office, self._bus)
        self._context: SimulationContext = SimulationContext(
            self._config, self._office, self._emitter, self._on_worker_error
        )

        self._lock: threading.Lock = threading.Lock()   # status/errors; never held while blocking
        self._status: SimulationStatus = SimulationStatus.CREATED
        self._errors: List[WorkerError] = []
        self._auto_stop_started: bool = False
        self._clean_stop: bool = True
        self._stopped: threading.Event = threading.Event()
        self._faculty: Optional[FacultyWorker] = None
        self._students: List[StudentWorker] = []

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------
    def subscribe(self, name: str = "", maxsize: int = 0) -> Subscription:
        """Get a private event queue. Call BEFORE ``start()`` to see every event."""
        return self._bus.subscribe(name, maxsize)

    def start(self) -> None:
        """Start the faculty thread and all student threads.

        Raises:
            RuntimeError: If the simulation was already started or stopped.
        """
        with self._lock:
            if self._status is not SimulationStatus.CREATED:
                raise RuntimeError("simulation already started (create a new controller)")
            self._status = SimulationStatus.RUNNING
            self._emitter.mark_start()
            cfg = self._config
            self._emitter.emit(
                EventType.SIMULATION_STARTED,
                "system",
                f"Simulation started: {cfg.num_students} students, "
                f"{cfg.waiting_chairs} chairs",
                faculty_state=FacultyState.AWAKE,
            )
            self._faculty = FacultyWorker(self._context)
            self._students = [
                StudentWorker(self._context, i) for i in range(cfg.num_students)
            ]
            self._faculty.start()
            for student in self._students:
                student.start()

    def stop(self, timeout: Optional[float] = None) -> bool:
        """Stop safely and join every thread. Idempotent and thread-safe.

        Works while students wait, faculty sleeps, or a consultation is running:
        ``OfficeState.request_shutdown`` wakes every blocked thread and settles
        an open consultation as "interrupted".

        Args:
            timeout: Seconds to wait for threads (default ``config.join_timeout``).

        Returns:
            ``True`` if every thread stopped cleanly, ``False`` if some thread
            did not stop in time (see ``errors``).
        """
        with self._lock:
            if self._status is SimulationStatus.CREATED:
                self._status = SimulationStatus.STOPPED  # never started: nothing to join
                self._bus.close()
                self._stopped.set()
                return True
            first_caller = self._status is SimulationStatus.RUNNING
            if first_caller:
                self._status = SimulationStatus.STOPPING

        if not first_caller:                            # someone else is stopping
            return self._stopped.wait(timeout) and self._clean_stop

        self._begin_shutdown()
        limit = self._config.join_timeout if timeout is None else timeout
        deadline = time.monotonic() + limit
        stuck: List[str] = []
        threads: List[threading.Thread] = list(self._students)
        if self._faculty is not None:
            threads.insert(0, self._faculty)
        for thread in threads:
            if thread is threading.current_thread():
                continue
            thread.join(timeout=max(0.0, deadline - time.monotonic()))
            if thread.is_alive():
                stuck.append(thread.name)

        for name in stuck:
            self._record_error(name, RuntimeError(f"thread {name} did not stop in time"))
        note = f" (did not stop: {', '.join(stuck)})" if stuck else ""
        self._emitter.emit(
            EventType.SIMULATION_STOPPED,
            "system",
            f"Simulation stopped: {self._office.completed_consultations} consultations "
            f"completed, {self._office.interrupted_consultations} interrupted{note}",
            faculty_state=FacultyState.STOPPED,
        )
        self._bus.close()                               # nothing is delivered after STOPPED
        self._clean_stop = not stuck
        with self._lock:
            self._status = SimulationStatus.STOPPED
        self._stopped.set()
        return self._clean_stop

    def wait_until_stopped(self, timeout: Optional[float] = None) -> bool:
        """Block until the simulation has fully stopped. ``True`` if it did."""
        return self._stopped.wait(timeout)

    @property
    def status(self) -> SimulationStatus:
        """Current lifecycle state."""
        with self._lock:
            return self._status

    @property
    def is_running(self) -> bool:
        """``True`` while the simulation is running normally."""
        return self.status is SimulationStatus.RUNNING

    @property
    def config(self) -> SimulationConfig:
        """The (immutable) configuration of this run."""
        return self._config

    def snapshot(self) -> OfficeSnapshot:
        """Consistent copy of the office state (queue, faculty, helped student)."""
        return self._office.snapshot()

    @property
    def completed_consultations(self) -> int:
        """Consultations that finished normally."""
        return self._office.completed_consultations

    @property
    def interrupted_consultations(self) -> int:
        """Consultations cut off by shutdown."""
        return self._office.interrupted_consultations

    @property
    def errors(self) -> Tuple[WorkerError, ...]:
        """Exceptions raised by worker threads so far (empty if all is well)."""
        with self._lock:
            return tuple(self._errors)

    def alive_workers(self) -> int:
        """Number of worker threads still running."""
        threads: List[threading.Thread] = list(self._students)
        if self._faculty is not None:
            threads.append(self._faculty)
        return sum(1 for thread in threads if thread.is_alive())

    def __enter__(self) -> "SimulationController":
        self.start()
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.stop()

    # ------------------------------------------------------------------
    # Internals
    # ------------------------------------------------------------------
    def _begin_shutdown(self) -> None:
        """Signal shutdown through the office, then free handshake waiters."""
        self._office.request_shutdown()                 # the official shutdown protocol
        self._context.release_handshakes()

    def _record_error(
        self,
        thread_name: str,
        exc: BaseException,
        student_id: Optional[int] = None,
    ) -> None:
        """Store an error and publish a WORKER_ERROR event."""
        error = WorkerError(
            thread_name=thread_name,
            exception=exc,
            traceback_text="".join(
                traceback.format_exception(type(exc), exc, exc.__traceback__)
            ),
            timestamp=time.time(),
        )
        with self._lock:
            self._errors.append(error)
        self._emitter.emit(
            EventType.WORKER_ERROR,
            thread_name,
            f"{thread_name} failed: {type(exc).__name__}: {exc}",
            student_id=student_id,
        )

    def _on_worker_error(
        self, thread_name: str, exc: BaseException, student_id: Optional[int]
    ) -> None:
        """Called by a crashing worker: record, shut down, and finish the run."""
        self._record_error(thread_name, exc, student_id)
        self._begin_shutdown()      # otherwise other threads could wait forever
        with self._lock:
            spawn = (
                self._status is SimulationStatus.RUNNING
                and not self._auto_stop_started
            )
            if spawn:
                self._auto_stop_started = True
        if spawn:
            # A worker cannot join itself, so a helper thread completes stop()
            # and guarantees SIMULATION_STOPPED is eventually published.
            threading.Thread(
                target=self.stop, name="simulation-auto-stop", daemon=True
            ).start()


# ======================================================================
# Self-tests (run: python simulation.py --selftest, or pytest simulation.py)
# ======================================================================
def _make_event(
    sequence: int, event_type: EventType = EventType.STUDENT_PROGRAMMING
) -> SimulationEvent:
    """Build a minimal event by hand for bus tests."""
    return SimulationEvent(
        sequence=sequence,
        timestamp=0.0,
        elapsed=0.0,
        event_type=event_type,
        actor="test",
        message="test",
        waiting_students=0,
        faculty_state=FacultyState.AWAKE,
        queue_snapshot=(),
        capacity=DEFAULT_CAPACITY,
    )


def _collect_until(
    subscription: Subscription, wanted: EventType, timeout: float = 5.0
) -> List[SimulationEvent]:
    """Read events until ``wanted`` arrives; return everything read."""
    seen: List[SimulationEvent] = []
    deadline = time.monotonic() + timeout
    while True:
        remaining = deadline - time.monotonic()
        assert remaining > 0, f"timed out waiting for {wanted.value}"
        event = subscription.get(timeout=remaining)
        seen.append(event)
        if event.event_type is wanted:
            return seen


def _count(events: List[SimulationEvent], event_type: EventType) -> int:
    return sum(1 for e in events if e.event_type is event_type)


def _expect_error(error: type, action: Callable[[], object]) -> None:
    try:
        action()
    except error:
        return
    raise AssertionError(f"expected {error.__name__}")


_ET = EventType
_NEXT_ALLOWED: Dict[Optional[EventType], set] = {
    None: {_ET.STUDENT_PROGRAMMING},
    _ET.STUDENT_PROGRAMMING: {_ET.STUDENT_ARRIVED},
    _ET.STUDENT_ARRIVED: {_ET.STUDENT_REJECTED, _ET.STUDENT_SEATED},
    _ET.STUDENT_REJECTED: {_ET.STUDENT_PROGRAMMING},
    _ET.STUDENT_SEATED: {_ET.STUDENT_CALLED},
    _ET.STUDENT_CALLED: {_ET.CONSULTATION_STARTED},
    _ET.CONSULTATION_STARTED: {_ET.CONSULTATION_COMPLETED, _ET.CONSULTATION_INTERRUPTED},
    _ET.CONSULTATION_COMPLETED: {_ET.STUDENT_PROGRAMMING},
    _ET.CONSULTATION_INTERRUPTED: set(),
}


def _check_student_protocol(events: List[SimulationEvent]) -> None:
    """Every student's events must follow the allowed state machine."""
    last: Dict[int, Optional[EventType]] = {}
    for event in events:
        if event.student_id is None or event.event_type in (
            _ET.FACULTY_AWAKENED,
            _ET.WORKER_ERROR,
        ):
            continue
        previous = last.get(event.student_id)
        assert event.event_type in _NEXT_ALLOWED[previous], (
            f"student {event.student_id}: {event.event_type.value} "
            f"after {previous.value if previous else 'nothing'}"
        )
        last[event.student_id] = event.event_type


def test_config_validation() -> None:
    config = SimulationConfig()
    assert config.num_students == 8
    assert config.waiting_chairs == DEFAULT_CAPACITY == 3
    assert config.programming_interval == (3.0, 7.0)
    assert config.consultation_interval == (2.0, 5.0)
    assert SimulationConfig.fast().programming_interval[1] < 1.0
    for bad in (
        {"num_students": 0},
        {"waiting_chairs": 0},
        {"programming_interval": (5.0, 1.0)},
        {"programming_interval": (-1.0, 2.0)},
        {"programming_interval": (1.0,)},
        {"consultation_interval": (0.0, 0.0)},
        {"consultation_interval": (1.0, float("nan"))},
        {"join_timeout": 0},
    ):
        _expect_error(ValueError, lambda bad=bad: SimulationConfig(**bad))  # type: ignore[arg-type]


def test_event_bus_independent_subscribers() -> None:
    bus = EventBus()
    gui = bus.subscribe("gui")
    stats = bus.subscribe("stats")
    tiny = bus.subscribe("tiny", maxsize=2)
    events = [_make_event(i) for i in range(1, 6)]
    for event in events:
        bus.publish(event)

    # Taking an event from one subscriber must not remove it from the other.
    assert gui.get_nowait() is events[0]
    assert stats.get_nowait() is events[0]
    assert gui.drain() == events[1:]
    assert stats.drain() == events[1:]
    assert gui.drain() == []
    assert tiny.drain() == events[:2] and tiny.dropped == 3

    gui.close()
    gui.close()                                  # idempotent
    bus.publish(_make_event(6))
    assert gui.drain() == [] and len(stats.drain()) == 1

    # Iteration ends right after SIMULATION_STOPPED.
    bus.publish(_make_event(7))
    bus.publish(_make_event(8, EventType.SIMULATION_STOPPED))
    assert [e.sequence for e in stats] == [7, 8]
    bus.close()
    bus.publish(_make_event(9))                  # ignored once closed
    assert stats.drain() == []
    _expect_error(RuntimeError, lambda: bus.subscribe("late"))


def test_full_run_event_protocol() -> None:
    """8 students, 3 chairs, heavy contention: protocol and invariants hold."""
    config = SimulationConfig(
        programming_interval=(0.02, 0.08),
        consultation_interval=(0.03, 0.08),
        random_seed=7,
    )
    controller = SimulationController(config)
    gui = controller.subscribe("gui")
    stats = controller.subscribe("stats")
    controller.start()
    threading.Event().wait(2.0)                  # let the simulation run
    assert controller.stop() is True

    events = gui.drain()
    assert events == stats.drain(), "subscribers must see identical streams"
    assert events[0].event_type is _ET.SIMULATION_STARTED
    assert events[-1].event_type is _ET.SIMULATION_STOPPED
    assert _count(events, _ET.SIMULATION_STOPPED) == 1
    assert [e.sequence for e in events] == list(range(1, len(events) + 1))

    _check_student_protocol(events)
    for event in events:
        assert len(event.queue_snapshot) <= 3 and event.capacity == 3
        assert event.waiting_students == len(event.queue_snapshot)
        if event.event_type in (_ET.STUDENT_CALLED, _ET.CONSULTATION_STARTED):
            assert event.being_helped == event.student_id
            assert event.student_id not in event.queue_snapshot

    assert _count(events, _ET.STUDENT_REJECTED) > 0, "chairs never filled up"
    assert _count(events, _ET.CONSULTATION_COMPLETED) > 5
    assert _count(events, _ET.CONSULTATION_COMPLETED) == controller.completed_consultations
    assert _count(events, _ET.CONSULTATION_INTERRUPTED) == controller.interrupted_consultations
    assert _count(events, _ET.STUDENT_CALLED) == _count(events, _ET.CONSULTATION_STARTED)
    assert controller.status is SimulationStatus.STOPPED
    assert controller.alive_workers() == 0 and not controller.errors


def test_faculty_sleep_wake_cycle() -> None:
    """One student: faculty sleeps, is woken, serves, and sleeps again."""
    config = SimulationConfig(
        num_students=1,
        programming_interval=(0.2, 0.2),
        consultation_interval=(0.05, 0.05),
    )
    controller = SimulationController(config)
    sub = controller.subscribe()
    controller.start()
    seen = _collect_until(sub, _ET.CONSULTATION_COMPLETED)
    assert controller.stop()
    seen += sub.drain()

    types = [e.event_type for e in seen if e.event_type is not _ET.STUDENT_PROGRAMMING]
    assert types[:8] == [
        _ET.SIMULATION_STARTED,
        _ET.FACULTY_SLEEPING,
        _ET.STUDENT_ARRIVED,
        _ET.STUDENT_SEATED,
        _ET.FACULTY_AWAKENED,
        _ET.STUDENT_CALLED,
        _ET.CONSULTATION_STARTED,
        _ET.CONSULTATION_COMPLETED,
    ], types
    sleeping = next(e for e in seen if e.event_type is _ET.FACULTY_SLEEPING)
    assert sleeping.faculty_state is FacultyState.SLEEPING
    started = next(e for e in seen if e.event_type is _ET.CONSULTATION_STARTED)
    assert started.faculty_state is FacultyState.CONSULTING and started.duration == 0.05


def test_stop_during_consultation() -> None:
    """Shutdown mid-consultation: interrupted once, everyone released quickly."""
    config = SimulationConfig(
        num_students=3,
        programming_interval=(0.01, 0.02),
        consultation_interval=(30.0, 30.0),      # would last 30 s without shutdown
    )
    controller = SimulationController(config)
    sub = controller.subscribe()
    controller.start()
    seen = _collect_until(sub, _ET.CONSULTATION_STARTED)
    threading.Event().wait(0.2)                  # other students sit in chairs
    began = time.monotonic()
    assert controller.stop() is True
    assert time.monotonic() - began < 3.0, "stop() waited for the long consultation"
    seen += sub.drain()

    assert _count(seen, _ET.CONSULTATION_INTERRUPTED) == 1
    assert _count(seen, _ET.CONSULTATION_COMPLETED) == 0
    assert controller.interrupted_consultations == 1
    assert controller.completed_consultations == 0
    assert seen[-1].event_type is _ET.SIMULATION_STOPPED
    assert seen[-1].faculty_state is FacultyState.STOPPED
    _check_student_protocol(seen)
    assert controller.alive_workers() == 0 and not controller.errors


def test_stop_while_idle() -> None:
    """Shutdown while faculty sleeps and every student is programming."""
    config = SimulationConfig(
        num_students=4,
        programming_interval=(30.0, 30.0),
        consultation_interval=(1.0, 1.0),
    )
    controller = SimulationController(config)
    sub = controller.subscribe()
    controller.start()
    seen = _collect_until(sub, _ET.FACULTY_SLEEPING)
    began = time.monotonic()
    assert controller.stop() is True
    assert time.monotonic() - began < 3.0
    seen += sub.drain()
    assert _count(seen, _ET.STUDENT_ARRIVED) == 0
    assert _count(seen, _ET.FACULTY_AWAKENED) == 0
    assert seen[-1].event_type is _ET.SIMULATION_STOPPED
    assert controller.alive_workers() == 0


def test_worker_exception_is_observable() -> None:
    """A crashing worker is reported, and the simulation still ends cleanly."""
    original = StudentWorker._main

    def failing_main(self: StudentWorker) -> None:
        if self.student_id == 2:
            raise ValueError("boom")
        original(self)

    StudentWorker._main = failing_main           # type: ignore[method-assign]
    try:
        controller = SimulationController(SimulationConfig.fast(num_students=4))
        sub = controller.subscribe()
        controller.start()
        assert controller.wait_until_stopped(timeout=8.0), "auto-stop did not finish"
    finally:
        StudentWorker._main = original           # type: ignore[method-assign]

    events = sub.drain()
    errors = [e for e in events if e.event_type is _ET.WORKER_ERROR]
    assert len(errors) == 1 and errors[0].student_id == 2 and "boom" in errors[0].message
    assert len(controller.errors) == 1
    assert isinstance(controller.errors[0].exception, ValueError)
    assert "boom" in controller.errors[0].traceback_text
    assert events[-1].event_type is _ET.SIMULATION_STOPPED
    assert controller.status is SimulationStatus.STOPPED
    assert controller.alive_workers() == 0


def test_lifecycle_guards() -> None:
    controller = SimulationController(SimulationConfig.fast(num_students=2))
    controller.start()
    _expect_error(RuntimeError, controller.start)
    assert controller.is_running
    assert controller.stop() is True
    assert controller.stop() is True             # idempotent
    assert controller.status is SimulationStatus.STOPPED
    _expect_error(RuntimeError, controller.start)
    _expect_error(RuntimeError, lambda: controller.subscribe())

    unstarted = SimulationController(SimulationConfig.fast())
    assert unstarted.stop() is True and unstarted.status is SimulationStatus.STOPPED

    with SimulationController(SimulationConfig.fast(num_students=2)) as managed:
        assert managed.is_running
    assert managed.status is SimulationStatus.STOPPED


ALL_TESTS: List[Callable[[], None]] = [
    test_config_validation,
    test_event_bus_independent_subscribers,
    test_full_run_event_protocol,
    test_faculty_sleep_wake_cycle,
    test_stop_during_consultation,
    test_stop_while_idle,
    test_worker_exception_is_observable,
    test_lifecycle_guards,
]


# ======================================================================
# Command-line demo / smoke test
# ======================================================================
def main(argv: Optional[List[str]] = None) -> int:
    """Run a console demo (``python simulation.py``) or the self-tests."""
    import argparse

    parser = argparse.ArgumentParser(description="Sleeping TA simulation (console demo)")
    parser.add_argument("--duration", type=float, default=15.0, help="seconds to run")
    parser.add_argument("--students", type=int, default=8, help="number of students")
    parser.add_argument("--fast", action="store_true", help="use short intervals")
    parser.add_argument("--seed", type=int, default=None, help="random seed")
    parser.add_argument("--selftest", action="store_true", help="run the built-in tests")
    args = parser.parse_args(argv)

    if args.selftest:
        for test in ALL_TESTS:
            test()
            print(f"PASS: {test.__name__}")
        return 0

    base = SimulationConfig.fast if args.fast else SimulationConfig
    controller = SimulationController(
        base(num_students=args.students, random_seed=args.seed)
    )
    console = controller.subscribe("console")
    controller.start()
    deadline = time.monotonic() + args.duration
    try:
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            try:
                print(format_event(console.get(timeout=remaining)))
            except queue.Empty:
                break
    except KeyboardInterrupt:
        print("\nInterrupted: stopping ...")
    finally:
        clean = controller.stop()
    for event in console.drain():                # includes SIMULATION_STOPPED
        print(format_event(event))
    print(
        f"\nClean shutdown: {clean} | completed: {controller.completed_consultations} "
        f"| interrupted: {controller.interrupted_consultations} "
        f"| errors: {len(controller.errors)}"
    )
    return 1 if controller.errors or not clean else 0


if __name__ == "__main__":
    raise SystemExit(main())

