from __future__ import annotations

import threading
from collections import deque
from dataclasses import dataclass
from enum import Enum
from typing import Callable, Deque, List, Optional, Tuple

DEFAULT_CAPACITY: int = 3


class AdmitResult(Enum):
    """Outcome of a student's attempt to take a waiting chair."""

    SEATED = "seated"        
    FULL = "full"           
    SHUTDOWN = "shutdown"    


@dataclass(frozen=True)
class OfficeSnapshot:
    """Immutable, consistent view of the office, taken under the mutex.

    ``faculty_sleeping`` is True only while the faculty has nothing to do
    (queue empty, no consultation running). It is never True while a student
    is seated in a chair or being helped.
    """

    waiting: Tuple[int, ...]   
    capacity: int
    faculty_sleeping: bool
    shutting_down: bool
    being_helped: Optional[int] = None 

    @property
    def occupied(self) -> int:
        """Number of waiting chairs currently in use."""
        return len(self.waiting)


class OfficeState:
    """Shared state of the faculty office plus all synchronization primitives.

    Typical usage by other modules::

        # Student thread
        result = office.try_admit(sid)
        if result is AdmitResult.SEATED:
            if office.wait_for_turn(sid):                  # faculty called me
                if office.wait_for_consultation_end(sid):  # faculty finished
                    ...  # NOW it is safe to go back to programming

        # Faculty thread
        sid = office.faculty_wait_for_student()            # may sleep
        if sid is not None:
            office.signal_student(sid)                     # "your turn"
            office.interruptible_sleep(consult_time)       # consulting
            office.finish_consultation(sid)                # safe even if shutdown
                                                           # interrupted the sleep

        # Controller
        office.request_shutdown()
    """

    def __init__(self, num_students: int, capacity: int = DEFAULT_CAPACITY) -> None:
        """Create the office.

        Args:
            num_students: Number of student threads (IDs are ``0..n-1``).
            capacity: Number of waiting chairs (default 3).

        Raises:
            ValueError: If ``num_students`` or ``capacity`` is below 1.
        """
        if num_students < 1:
            raise ValueError("num_students must be >= 1")
        if capacity < 1:
            raise ValueError("capacity must be >= 1")

        self.num_students: int = num_students
        self.capacity: int = capacity

        self._waiting: Deque[int] = deque()        
        self._faculty_sleeping: bool = False       
        self._being_helped: Optional[int] = None   
        self._consult_done: List[bool] = [False] * num_students
        self._consult_interrupted: bool = False
        self._completed_count: int = 0      
        self._interrupted_count: int = 0    

        self._mutex: threading.Lock = threading.Lock()
        self._faculty_sem: threading.Semaphore = threading.Semaphore(0)
        self._student_sems: List[threading.Semaphore] = [
            threading.Semaphore(0) for _ in range(num_students)
        ]
        self._done_sems: List[threading.Semaphore] = [
            threading.Semaphore(0) for _ in range(num_students)
        ]
        self.shutdown_event: threading.Event = threading.Event()


    def try_admit(self, student_id: int) -> AdmitResult:
        """Atomically try to take a waiting chair.

        The capacity check and the insertion happen inside ONE acquisition of
        the mutex, so the queue can never exceed ``capacity``. Waking the
        faculty (``_faculty_sem.release()``) happens AFTER the mutex is dropped.

        Balance: exactly one faculty permit is released per SEATED student and
        none for FULL / SHUTDOWN results.

        Args:
            student_id: ID of the arriving student.

        Returns:
            ``SEATED``, ``FULL`` or ``SHUTDOWN``.

        Raises:
            RuntimeError: If the student is already seated or being helped
                (a protocol bug in the caller that would unbalance semaphores).
        """
        self._check_id(student_id)

        with self._mutex:                       
            if self.shutdown_event.is_set():
                return AdmitResult.SHUTDOWN
            if student_id in self._waiting or student_id == self._being_helped:
                raise RuntimeError(
                    f"student {student_id} is already in the office"
                )
            if len(self._waiting) >= self.capacity:
                return AdmitResult.FULL
            self._waiting.append(student_id)    
            
            self._faculty_sleeping = False
       

        self._faculty_sem.release()             
        return AdmitResult.SEATED

    def wait_for_turn(self, student_id: int) -> bool:
        """Block (mutex NOT held) until faculty calls this student.

        After waking, the student verifies the wake-up was genuine: faculty must
        have dequeued THIS student (``_being_helped == student_id``) AND the
        simulation must not be shutting down. A shutdown release satisfies
        neither condition for a student who was never called, and a student who
        was called but sees shutdown also gets ``False``.

        Args:
            student_id: ID of the seated student.

        Returns:
            ``True`` only for a genuine faculty call. ``False`` means shutdown;
            the caller must exit instead of treating it as a consultation.
        """
        self._check_id(student_id)
        self._student_sems[student_id].acquire()    # blocks with no lock held
        with self._mutex:
            called = self._being_helped == student_id
            return called and not self.shutdown_event.is_set()

    def wait_for_consultation_end(self, student_id: int) -> bool:
        """Block (mutex NOT held) until faculty finishes helping this student.

        A student must call this after a successful ``wait_for_turn`` and must
        not return to programming until it returns ``True``. The wake-up is
        genuine only if ``finish_consultation`` marked it (``_consult_done``);
        a shutdown wake-up leaves that mark unset.

        Args:
            student_id: ID of the student being helped.

        Returns:
            ``True`` if the consultation really finished, ``False`` if the
            wake-up came from shutdown (consultation interrupted).
        """
        self._check_id(student_id)
        self._done_sems[student_id].acquire()       # blocks with no lock held
        with self._mutex:
            finished = self._consult_done[student_id]
            self._consult_done[student_id] = False  # consume the mark
            return finished


    def faculty_wait_for_student(self) -> Optional[int]:
        """Sleep until a student is waiting, then dequeue the head (FIFO).

        Steps:
          1. Under the mutex: if the queue is empty, mark faculty as sleeping.
             The decision "queue empty -> sleeping" is made in the same
             critical section that students use to insert, so it cannot go
             stale. If the queue is not empty, the flag stays False and the
             semaphore acquire below returns (almost) immediately.
          2. Drop the mutex, then block on ``_faculty_sem``.
          3. Under the mutex again: clear the flag, re-check shutdown, pop the
             head and record it as ``_being_helped``.

        Note: the flag flips to "sleeping" an instant BEFORE the OS actually
        blocks the thread. That is intended: the faculty already has nothing to
        do, and any arriving student clears the flag immediately.

        Returns:
            The student ID at the head of the queue, or ``None`` on shutdown.

        Raises:
            RuntimeError: If the previous consultation was never finished with
                ``finish_consultation``, or if the queue and semaphore are
                inconsistent (both indicate a bug).
        """
        with self._mutex:
            if self.shutdown_event.is_set():
                return None                    
            if not self._waiting:
                self._faculty_sleeping = True

        self._faculty_sem.acquire()

        with self._mutex:
            self._faculty_sleeping = False
            if self.shutdown_event.is_set():
                return None                     
            if self._being_helped is not None:
                raise RuntimeError(
                    "finish_consultation() was not called for student "
                    f"{self._being_helped}"
                )
            if not self._waiting:
                raise RuntimeError("faculty permit without a waiting student")
            student_id = self._waiting.popleft()   
            self._being_helped = student_id
            self._consult_done[student_id] = False
            return student_id

    def signal_student(self, student_id: int) -> None:
        """Tell the dequeued student "it is your turn" (no mutex held while releasing).

        Balance: allowed exactly for the student currently recorded as being
        helped, so each dequeue produces one turn permit.

        Args:
            student_id: ID returned by :meth:`faculty_wait_for_student`.

        Raises:
            RuntimeError: If that student was not dequeued by the faculty.
        """
        self._check_id(student_id)
        with self._mutex:
            if self._being_helped != student_id:
                raise RuntimeError(f"student {student_id} was not dequeued")
        self._student_sems[student_id].release()

    def finish_consultation(self, student_id: int) -> None:
        """Resolve the consultation of ``student_id`` (see "Race rule" above).

        ``interruptible_sleep()`` returning True does not decide anything: the
        outcome is decided here, inside the mutex, by whichever of this method
        and ``request_shutdown`` enters its critical section FIRST.

        * Completion wins: the consultation is counted as completed, faculty is
          freed, and the student receives its single "finished" notification.
        * Shutdown already won: the consultation was counted as interrupted and
          the student was already notified by ``request_shutdown``. This call
          then only frees faculty and returns. It counts nothing and releases
          nothing, so the student never gets a second notification.

        It is therefore safe to call this after ``interruptible_sleep`` returns
        either True or False. Faculty is freed (``being_helped`` cleared) BEFORE
        the student is woken, so a snapshot never shows a student who is back at
        work but still "helped".

        Args:
            student_id: ID of the student who was being helped.

        Raises:
            RuntimeError: If that student is not the one being helped.
        """
        self._check_id(student_id)
        with self._mutex:                      
            if self._being_helped != student_id:
                raise RuntimeError(f"student {student_id} is not being helped")
            self._being_helped = None
            if self._consult_interrupted:
                
                self._consult_interrupted = False
                return
            self._consult_done[student_id] = True   
            self._completed_count += 1
     
        self._done_sems[student_id].release()   


    def request_shutdown(self) -> None:
        """Signal every thread to stop. Idempotent and safe to call repeatedly.

        Order matters: the shutdown flag is set FIRST (under the mutex), and the
        semaphores are released afterwards (outside the mutex). Any thread woken
        by these releases therefore always sees the flag already set.

        If a consultation is open (``_being_helped``) at this moment, shutdown
        WINS the race: it is recorded as interrupted, in the same critical
        section that sets the flag, and exactly that student's done semaphore is
        released (once). Only the helped student can be waiting on a done
        semaphore, so no other done semaphore needs a permit.

        Covers every blocked state:
          * faculty asleep          -> woken via ``_faculty_sem``
          * faculty consulting      -> ``interruptible_sleep`` returns early
          * student in a chair      -> woken via ``_student_sems``
          * student being helped    -> woken via its ``_done_sems`` entry
          * student programming     -> ``interruptible_sleep`` returns early
        """
        with self._mutex:                      
            if self.shutdown_event.is_set():
                return                          
            self.shutdown_event.set()
            helped = self._being_helped
            if helped is not None:
                self._consult_interrupted = True
                self._interrupted_count += 1
        # --- mutex released here ---

        self._faculty_sem.release()
        for sem in self._student_sems:
            sem.release()
        if helped is not None:
            self._done_sems[helped].release()   
    @property
    def is_shutting_down(self) -> bool:
        """``True`` once shutdown has been requested."""
        return self.shutdown_event.is_set()

    @property
    def completed_consultations(self) -> int:
        """Consultations that finished normally (completion won the race)."""
        with self._mutex:
            return self._completed_count

    @property
    def interrupted_consultations(self) -> int:
        """Consultations cut off by shutdown (shutdown won the race)."""
        with self._mutex:
            return self._interrupted_count

    def interruptible_sleep(self, seconds: float) -> bool:
        """Sleep for ``seconds`` but wake immediately on shutdown.

        Use this for programming time and consultation time instead of
        ``time.sleep``. This class never calls it while holding the mutex, and
        callers must not either.

        Returns:
            ``True`` if the full duration elapsed, ``False`` if shutdown
            interrupted it. For a consultation, ``True`` alone does not mean it
            counts as completed: ``finish_consultation`` decides (Race rule).
        """
        return not self.shutdown_event.wait(timeout=seconds)

    def snapshot(self) -> OfficeSnapshot:
        """Return a consistent copy of the current office state."""
        with self._mutex:
            return OfficeSnapshot(
                waiting=tuple(self._waiting),
                capacity=self.capacity,
                faculty_sleeping=self._faculty_sleeping,
                shutting_down=self.shutdown_event.is_set(),
                being_helped=self._being_helped,
            )

    def _check_id(self, student_id: int) -> None:
        """Raise ``ValueError`` if ``student_id`` is out of range."""
        if not 0 <= student_id < self.num_students:
            raise ValueError(
                f"student_id {student_id} out of range 0..{self.num_students - 1}"
            )


import time  

def _wait_until(predicate: Callable[[], bool], timeout: float = 2.0) -> bool:
    """Poll ``predicate`` until it is True or ``timeout`` expires."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.005)
    return predicate()


def _arrive_simultaneously(office: OfficeState, ids: List[int]) -> List[AdmitResult]:
    """Start one thread per ID; all call ``try_admit`` at the same instant."""
    barrier = threading.Barrier(len(ids))
    results: List[Optional[AdmitResult]] = [None] * len(ids)

    def arrive(index: int) -> None:
        barrier.wait()                         
        results[index] = office.try_admit(ids[index])

    threads = [threading.Thread(target=arrive, args=(i,)) for i in range(len(ids))]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=5)
        assert not t.is_alive(), "arrival thread hung"
    return [r for r in results if r is not None]


def _run_workload(
    office: OfficeState,
    num_students: int,
    rounds: int,
    consult_seconds: float = 0.001,
    think_seconds: float = 0.0005,
) -> Tuple[List[int], List[int], threading.Thread, List[BaseException]]:
    """Run a small real simulation using ONLY the public interface.

    Returns (seated_counts, served_counter, faculty_thread, errors). Waits for
    all student threads to finish; the caller shuts the faculty down.
    """
    seated_counts = [0] * num_students
    served = [0]                                # list so the thread can mutate it
    errors: List[BaseException] = []

    def faculty() -> None:
        try:
            while True:
                sid = office.faculty_wait_for_student()
                if sid is None:
                    return
                office.signal_student(sid)
                if not office.interruptible_sleep(consult_seconds):
                    return
                office.finish_consultation(sid)     
        except BaseException as exc:            
            errors.append(exc)

    def student(sid: int) -> None:
        try:
            for _ in range(rounds):
                result = office.try_admit(sid)
                if result is AdmitResult.SHUTDOWN:
                    return
                if result is AdmitResult.SEATED:
                    seated_counts[sid] += 1
                    if not office.wait_for_turn(sid):
                        return
                    if not office.wait_for_consultation_end(sid):
                        return
                if not office.interruptible_sleep(think_seconds):
                    return
        except BaseException as exc:
            errors.append(exc)

    faculty_thread = threading.Thread(target=faculty)
    faculty_thread.start()
    students = [threading.Thread(target=student, args=(i,)) for i in range(num_students)]
    for t in students:
        t.start()
    for t in students:
        t.join(timeout=30)
        assert not t.is_alive(), "student thread hung"
    served[0] = office.completed_consultations  
    return seated_counts, served, faculty_thread, errors


def _start_sampler(office: OfficeState):
    """Background thread that keeps checking snapshot invariants."""
    stop = threading.Event()
    stats = {"samples": 0, "max_occupied": 0, "bad_sleep": 0, "bad_serving": 0}

    def run() -> None:
        while not stop.is_set():
            snap = office.snapshot()
            stats["samples"] += 1
            stats["max_occupied"] = max(stats["max_occupied"], snap.occupied)
            if snap.faculty_sleeping and (snap.occupied > 0 or snap.being_helped is not None):
                stats["bad_sleep"] += 1         
            if snap.being_helped is not None and snap.being_helped in snap.waiting:
                stats["bad_serving"] += 1       
            time.sleep(0.0002)

    thread = threading.Thread(target=run)
    thread.start()
    return stop, stats, thread


class _SpyLock:
    """Lock wrapper that remembers which thread currently holds it."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._owner: Optional[int] = None
        self.violations: List[str] = []

    def __enter__(self) -> "_SpyLock":
        self._lock.acquire()
        self._owner = threading.get_ident()
        return self

    def __exit__(self, *exc_info: object) -> None:
        self._owner = None
        self._lock.release()

    def held_by_current_thread(self) -> bool:
        return self._owner == threading.get_ident()


class _SpySemaphore(threading.Semaphore):
    """Semaphore that records a violation if a BLOCKING acquire happens under the mutex."""

    def __init__(self, spy: _SpyLock) -> None:
        super().__init__(0)
        self._spy = spy

    def acquire(self, blocking: bool = True, timeout: Optional[float] = None) -> bool:
        if blocking and self._spy.held_by_current_thread():
            self._spy.violations.append("blocking semaphore acquire while holding mutex")
        return super().acquire(blocking, timeout)


class _SpyEvent(threading.Event):
    """Event that records a violation if ``wait`` (a blocking sleep) happens under the mutex."""

    def __init__(self, spy: _SpyLock) -> None:
        super().__init__()
        self._spy = spy

    def wait(self, timeout: Optional[float] = None) -> bool:
        if self._spy.held_by_current_thread():
            self._spy.violations.append("blocking sleep while holding mutex")
        return super().wait(timeout)


def _install_spies(office: OfficeState) -> _SpyLock:
    """Swap the office's primitives for spying versions (call before threads start)."""
    spy = _SpyLock()
    office._mutex = spy                                          # type: ignore[assignment]
    office._faculty_sem = _SpySemaphore(spy)
    office._student_sems = [_SpySemaphore(spy) for _ in range(office.num_students)]
    office._done_sems = [_SpySemaphore(spy) for _ in range(office.num_students)]
    office.shutdown_event = _SpyEvent(spy)
    return spy


def _expect_runtime_error(action: Callable[[], object]) -> None:
    """Assert that ``action()`` raises RuntimeError."""
    try:
        action()
    except RuntimeError:
        return
    raise AssertionError("expected RuntimeError")


# ------------------------------- tests --------------------------------
def test_only_three_students_can_wait() -> None:
    """10 students arrive simultaneously; exactly 3 may occupy chairs."""
    office = OfficeState(10)
    results = _arrive_simultaneously(office, list(range(10)))
    snap = office.snapshot()

    assert results.count(AdmitResult.SEATED) == 3
    assert results.count(AdmitResult.FULL) == 7
    assert snap.occupied == 3, f"queue holds {snap.occupied}, expected 3"


def test_repeated_concurrent_arrivals() -> None:
    """Repeat the simultaneous-arrival race many times; capacity must never break."""
    for round_number in range(200):
        office = OfficeState(8)
        results = _arrive_simultaneously(office, list(range(8)))
        assert results.count(AdmitResult.SEATED) == 3, f"round {round_number}"
        assert office.snapshot().occupied == 3, f"round {round_number}"
        # Faculty permits must equal accepted students exactly.
        for _ in range(3):
            assert office._faculty_sem.acquire(blocking=False)
        assert not office._faculty_sem.acquire(blocking=False)


def test_fifo_and_chair_reuse() -> None:
    """Dequeue order matches arrival order and freed chairs can be reused."""
    office = OfficeState(num_students=5)
    for sid in (2, 0, 4):
        assert office.try_admit(sid) is AdmitResult.SEATED
    assert office.try_admit(1) is AdmitResult.FULL

    def serve_next() -> int:
        sid = office.faculty_wait_for_student()
        assert sid is not None
        office.signal_student(sid)
        office.finish_consultation(sid)
        return sid

    assert serve_next() == 2
    assert office.try_admit(1) is AdmitResult.SEATED   
    assert [serve_next() for _ in range(3)] == [0, 4, 1]
    assert office.snapshot().occupied == 0


def test_faculty_sleeping_state_is_accurate() -> None:
    """Sleeping flag is True only when idle, and is cleared by the arriving student."""
    office = OfficeState(2)
    assert not office.snapshot().faculty_sleeping      

    got: List[Optional[int]] = []
    thread = threading.Thread(target=lambda: got.append(office.faculty_wait_for_student()))
    thread.start()
    assert _wait_until(lambda: office.snapshot().faculty_sleeping)
    snap = office.snapshot()
    assert snap.faculty_sleeping and snap.occupied == 0 and snap.being_helped is None

    assert office.try_admit(1) is AdmitResult.SEATED
    assert not office.snapshot().faculty_sleeping
    thread.join(timeout=2)
    assert got == [1]
    assert office.snapshot().being_helped == 1


def test_shutdown_wakeup_is_never_a_genuine_call() -> None:
    """Only a real faculty call yields True; shutdown wake-ups always yield False."""
    office = OfficeState(3)
    for sid in (0, 1, 2):
        assert office.try_admit(sid) is AdmitResult.SEATED

    assert office.faculty_wait_for_student() == 0
    office.signal_student(0)
    assert office.wait_for_turn(0) is True
    office.finish_consultation(0)
    assert office.wait_for_consultation_end(0) is True

    assert office.faculty_wait_for_student() == 1
    office.signal_student(1)
    office.request_shutdown()
    assert office.wait_for_turn(1) is False

    assert office.wait_for_turn(2) is False
    assert office.faculty_wait_for_student() is None


def test_shutdown_with_students_waiting() -> None:
    """Students blocked in chairs are all released by shutdown."""
    office = OfficeState(4)
    for sid in (0, 1, 2):
        assert office.try_admit(sid) is AdmitResult.SEATED

    results: dict = {}

    def student(sid: int) -> None:
        results[sid] = office.wait_for_turn(sid)

    threads = [threading.Thread(target=student, args=(sid,)) for sid in (0, 1, 2)]
    for t in threads:
        t.start()
    time.sleep(0.1)                              # let them block
    office.request_shutdown()
    office.request_shutdown()                    # idempotent
    for t in threads:
        t.join(timeout=2)
        assert not t.is_alive(), "waiting student failed to stop"

    assert results == {0: False, 1: False, 2: False}
    assert office.faculty_wait_for_student() is None
    assert office.try_admit(3) is AdmitResult.SHUTDOWN


def test_shutdown_during_consultation() -> None:
    """Shutdown interrupts a long consultation and frees every blocked thread."""
    office = OfficeState(3)
    consulting = threading.Event()
    got_turn = threading.Event()
    results: dict = {}

    def faculty() -> None:
        sid = office.faculty_wait_for_student()
        assert sid == 0
        office.signal_student(sid)
        consulting.set()
        results["faculty_completed"] = office.interruptible_sleep(30)  # long consult
        if results["faculty_completed"]:
            office.finish_consultation(sid)

    def helped_student() -> None:
        results["turn"] = office.wait_for_turn(0)
        got_turn.set()
        results["finished"] = office.wait_for_consultation_end(0)

    def waiting_student() -> None:
        results["waiting"] = office.wait_for_turn(1)

    assert office.try_admit(0) is AdmitResult.SEATED
    threads = [threading.Thread(target=faculty), threading.Thread(target=helped_student)]
    for t in threads:
        t.start()
    assert office.try_admit(1) is AdmitResult.SEATED
    threads.append(threading.Thread(target=waiting_student))
    threads[-1].start()

    assert consulting.wait(2) and got_turn.wait(2)
    time.sleep(0.1)                              
    started = time.monotonic()
    office.request_shutdown()
    for t in threads:
        t.join(timeout=2)
        assert not t.is_alive(), "thread failed to stop"

    assert time.monotonic() - started < 2, "shutdown waited for the 30 s consultation"
    assert results == {
        "faculty_completed": False,   
        "turn": True,                 
        "finished": False,            
        "waiting": False,             
    }
    assert office.completed_consultations == 0
    assert office.interrupted_consultations == 1


def test_student_waits_until_consultation_finishes() -> None:
    """A student stays blocked until faculty calls finish_consultation."""
    office = OfficeState(2)
    assert office.try_admit(0) is AdmitResult.SEATED
    assert office.faculty_wait_for_student() == 0
    office.signal_student(0)

    outcome: List[Tuple[bool, float]] = []

    def student() -> None:
        if office.wait_for_turn(0):
            finished = office.wait_for_consultation_end(0)
            outcome.append((finished, time.monotonic()))

    thread = threading.Thread(target=student)
    thread.start()
    time.sleep(0.2)
    assert thread.is_alive(), "student returned while faculty was still helping"
    assert not outcome
    assert office.snapshot().being_helped == 0

    finish_time = time.monotonic()
    office.finish_consultation(0)
    thread.join(timeout=2)
    assert outcome and outcome[0][0] is True and outcome[0][1] >= finish_time
    assert office.snapshot().being_helped is None


def test_stress_balance_and_invariants() -> None:
    """Many students, real faculty loop: invariants hold and signals balance."""
    office = OfficeState(num_students=8)
    stop, stats, sampler = _start_sampler(office)
    seated, served, faculty, errors = _run_workload(office, 8, rounds=40)


    snap = office.snapshot()
    assert snap.occupied == 0 and snap.being_helped is None
    assert not errors, errors
    assert sum(seated) > 0
    assert sum(seated) == served[0], "accepted students != served students"
    assert office.interrupted_consultations == 0
  
    assert not office._faculty_sem.acquire(blocking=False)
    assert not any(s.acquire(blocking=False) for s in office._student_sems)
    assert not any(s.acquire(blocking=False) for s in office._done_sems)

    office.request_shutdown()
    faculty.join(timeout=2)
    assert not faculty.is_alive()
    stop.set()
    sampler.join(timeout=2)

    assert stats["samples"] > 0
    assert stats["max_occupied"] <= 3
    assert stats["bad_sleep"] == 0, "snapshot showed faculty asleep while busy"
    assert stats["bad_serving"] == 0
    assert not office.snapshot().faculty_sleeping


def test_no_blocking_call_while_holding_mutex() -> None:
    """Spy primitives prove no blocking acquire/sleep ever happens under the mutex."""
    office = OfficeState(num_students=5)
    spy = _install_spies(office)
    seated, served, faculty, errors = _run_workload(office, 5, rounds=15)
    office.request_shutdown()
    faculty.join(timeout=2)

    assert not errors, errors
    assert sum(seated) > 0 and sum(seated) == served[0]
    assert spy.violations == [], spy.violations


def test_protocol_misuse_is_rejected() -> None:
    """Calls that would unbalance the semaphores raise instead of corrupting state."""
    office = OfficeState(3)
    assert office.try_admit(0) is AdmitResult.SEATED
    _expect_runtime_error(lambda: office.signal_student(0))        # not dequeued yet
    _expect_runtime_error(lambda: office.finish_consultation(0))   # not being helped
    _expect_runtime_error(lambda: office.try_admit(0))             # already seated

    assert office.faculty_wait_for_student() == 0
    _expect_runtime_error(lambda: office.try_admit(0))             # being helped
    _expect_runtime_error(lambda: office.signal_student(1))        # wrong student
    assert office.snapshot().occupied == 0                         # state unchanged


def _consultation_race(shutdown_wins: bool) -> None:
    """Force the exact interleaving between ``interruptible_sleep()`` returning
    True and ``finish_consultation()`` being called. No timing luck involved:
    the faculty thread is parked inside the race window with Events, and the
    main thread decides which side enters the mutex first.
    """
    office = OfficeState(2)
    assert office.try_admit(0) is AdmitResult.SEATED
    assert office.faculty_wait_for_student() == 0
    office.signal_student(0)

    slept = threading.Event()            
    go = threading.Event()               
    finish_returned = threading.Event()  
    got_turn = threading.Event()         
    outcome: List[bool] = []
    errors: List[BaseException] = []

    def faculty() -> None:
        try:
            assert office.interruptible_sleep(0.0) is True   
            slept.set()
            assert go.wait(5)                # parked INSIDE the race window
            office.finish_consultation(0)    # must never raise, even if late
        except BaseException as exc:
            errors.append(exc)
        finally:
            finish_returned.set()

    def student() -> None:
        turn = office.wait_for_turn(0)
        got_turn.set()
        if turn:
            outcome.append(office.wait_for_consultation_end(0))

    threads = [threading.Thread(target=faculty), threading.Thread(target=student)]
    for t in threads:
        t.start()
    assert slept.wait(2) and got_turn.wait(2)

    if shutdown_wins:
        office.request_shutdown()            # shutdown enters the mutex first...
        go.set()                             # ...then the late finish runs
        assert finish_returned.wait(2)
    else:
        go.set()                             # completion enters the mutex first...
        assert finish_returned.wait(2)
        office.request_shutdown()            # ...then shutdown arrives

    for t in threads:
        t.join(timeout=2)
        assert not t.is_alive(), "thread failed to stop"

    assert not errors, errors
    assert outcome == [not shutdown_wins], outcome        # student saw ONE outcome
    assert office.completed_consultations == (0 if shutdown_wins else 1)
    assert office.interrupted_consultations == (1 if shutdown_wins else 0)
    # Exactly one notification was delivered: nothing is left on the semaphore.
    assert not office._done_sems[0].acquire(blocking=False)
    assert office.snapshot().being_helped is None


def test_consultation_race_shutdown_wins() -> None:
    """Shutdown first, late finish second: interrupted, one notification, no error."""
    _consultation_race(shutdown_wins=True)


def test_consultation_race_completion_wins() -> None:
    """Finish first, shutdown second: completed, one notification."""
    _consultation_race(shutdown_wins=False)


if __name__ == "__main__":
    ALL_TESTS = [
        test_only_three_students_can_wait,
        test_repeated_concurrent_arrivals,
        test_fifo_and_chair_reuse,
        test_faculty_sleeping_state_is_accurate,
        test_shutdown_wakeup_is_never_a_genuine_call,
        test_shutdown_with_students_waiting,
        test_shutdown_during_consultation,
        test_student_waits_until_consultation_finishes,
        test_stress_balance_and_invariants,
        test_no_blocking_call_while_holding_mutex,
        test_protocol_misuse_is_rejected,
        test_consultation_race_shutdown_wins,
        test_consultation_race_completion_wins,
    ]
    for test in ALL_TESTS:
        test()
        print(f"PASS: {test.__name__}")

