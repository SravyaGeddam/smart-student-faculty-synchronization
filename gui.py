"""Tkinter frontend for the existing Smart Student-Faculty simulation backend.

This file only presents backend events. It does not implement analytics,
synchronization, student threads, or the waiting queue.
"""
from __future__ import annotations

import queue
import threading
import tkinter as tk
from datetime import datetime

from animations import StudentCharacter, draw_faculty
from simulation import EventType, FacultyState, SimulationConfig, SimulationController
from statistics import SimulationStatistics
from logger import SimulationLogger

BG = "#101B2D"
PANEL = "#1C2B43"
CANVAS_BG = "#263A56"
MUTED = "#AFC4DD"
GREEN = "#16A085"
RED = "#D9534F"
GOLD = "#F0C674"


class StudentFacultyGUI:
    def __init__(self, root: tk.Tk) -> None:
        self.root = root
        self.root.title("Smart Student-Faculty Synchronization Simulator")
        self.root.geometry("1220x850")
        self.root.minsize(1000, 720)
        self.root.configure(bg=BG)

        self.controller: SimulationController | None = None
        self.subscription = None
        self.statistics: SimulationStatistics | None = None
        self.logger: SimulationLogger | None = None
        self.analytics_label = None
        self.running = False
        self.stopping = False
        self.closing = False
        self.stop_errors: queue.Queue[str] = queue.Queue()

        self.root.protocol("WM_DELETE_WINDOW", self.close_window)
        self._build_header()
        self._build_controls()
        self._build_visual_area()
        self._build_analytics_panel()
        self._build_event_log()
        self.root.after(80, self.poll_events)

    def _build_analytics_panel(self) -> None:
     frame = tk.LabelFrame(
        self.root,
        text=" LIVE ANALYTICS ",
        bg=PANEL,
        fg="white",
        font=("Segoe UI", 10, "bold")
     )
     frame.pack(fill="x", padx=24, pady=4)

     self.analytics_label = tk.Label(
        frame,
        text="Completed: 0  |  Rejected: 0  |  Waiting: 0  |  Faculty utilization: 0%",
        bg=PANEL,
        fg="#C5D8EB",
        font=("Segoe UI", 9),
        anchor="w"
     )
     self.analytics_label.pack(fill="x", padx=10, pady=8)

    def _build_header(self) -> None:
        header = tk.Frame(self.root, bg=BG)
        header.pack(fill="x", padx=24, pady=(18, 8))
        tk.Label(header, text="SMART STUDENT-FACULTY SIMULATOR",
                 font=("Segoe UI", 21, "bold"), bg=BG, fg="white").pack(anchor="w")
        tk.Label(header, text="OPERATING SYSTEMS  |  THREAD SYNCHRONIZATION",
                 font=("Segoe UI", 10), bg=BG, fg=MUTED).pack(anchor="w", pady=3)

    def _build_controls(self) -> None:
        bar = tk.Frame(self.root, bg=PANEL)
        bar.pack(fill="x", padx=24, pady=8)
        self.start_button = tk.Button(
            bar, text="▶  START SIMULATION", command=self.start_simulation,
            bg=GREEN, fg="white", activebackground="#138D75", activeforeground="white",
            font=("Segoe UI", 10, "bold"), relief="flat", padx=15, pady=9,
            cursor="hand2")
        self.start_button.pack(side="left", padx=12, pady=10)
        self.stop_button = tk.Button(
            bar, text="■  STOP SIMULATION", command=self.stop_simulation,
            bg=RED, fg="white", activebackground="#B9433F", activeforeground="white",
            font=("Segoe UI", 10, "bold"), relief="flat", padx=15, pady=9,
            state="disabled", cursor="hand2")
        self.stop_button.pack(side="left", padx=5, pady=10)
        self.status_label = tk.Label(bar, text="● IDLE", bg=PANEL, fg=GOLD,
                                     font=("Segoe UI", 11, "bold"))
        self.status_label.pack(side="right", padx=20)

    def _build_visual_area(self) -> None:
        area = tk.Frame(self.root, bg=BG)
        area.pack(fill="both", expand=True, padx=24, pady=10)
        area.columnconfigure(0, weight=3)
        area.columnconfigure(1, weight=2)
        area.rowconfigure(0, weight=1)

        office = tk.LabelFrame(area, text=" FACULTY OFFICE ", bg=PANEL, fg="white",
                               font=("Segoe UI", 11, "bold"), labelanchor="n")
        office.grid(row=0, column=0, sticky="nsew", padx=(0, 9))
        self.office_canvas = tk.Canvas(office, bg=CANVAS_BG, highlightthickness=0,
                                       width=600, height=430)
        self.office_canvas.pack(fill="both", expand=True, padx=10, pady=10)
        self.faculty_items = draw_faculty(self.office_canvas, center_x=290)
        self.office_canvas.create_text(
            290, 390, text="The faculty serves students in FIFO order",
            fill=MUTED, font=("Segoe UI", 9))

        waiting = tk.LabelFrame(area, text=" STUDENT WAITING ROOM ", bg=PANEL, fg="white",
                                font=("Segoe UI", 11, "bold"), labelanchor="n")
        waiting.grid(row=0, column=1, sticky="nsew", padx=(9, 0))
        self.waiting_canvas = tk.Canvas(waiting, bg=CANVAS_BG, highlightthickness=0,
                                        width=430, height=430)
        self.waiting_canvas.pack(fill="both", expand=True, padx=10, pady=10)
        self._build_waiting_room()

    def _build_waiting_room(self) -> None:
        c = self.waiting_canvas
        c.create_text(210, 30, text="WAITING CHAIRS  •  CAPACITY: 3",
                      fill=MUTED, font=("Segoe UI", 10, "bold"))
        self.characters: list[StudentCharacter] = []
        self.empty_labels: list[int] = []
        positions = (85, 210, 335)
        for index, x in enumerate(positions):
            # Character is hidden until its chair is occupied.
            character = StudentCharacter(c, x=x, y=175)
            self.characters.append(character)
            empty = c.create_text(x, 185, text="EMPTY", fill="white",
                                  font=("Segoe UI", 9, "bold"))
            self.empty_labels.append(empty)
            c.create_rectangle(x-38, 270, x+38, 305, fill="#405A78",
                               outline="#AFC4DD", width=2)
            c.create_line(x-30, 305, x-30, 325, fill="#AFC4DD", width=4)
            c.create_line(x+30, 305, x+30, 325, fill="#AFC4DD", width=4)
            c.create_text(x, 345, text=f"Chair {index + 1}", fill=MUTED,
                          font=("Segoe UI", 9))
        self.waiting_count_label = c.create_text(
            210, 395, text="Students waiting: 0 / 3", fill="white",
            font=("Segoe UI", 11, "bold"))

    def _build_event_log(self) -> None:
        frame = tk.LabelFrame(self.root, text=" LIVE EVENT LOG ", bg=PANEL, fg="white",
                              font=("Segoe UI", 10, "bold"))
        frame.pack(fill="x", padx=24, pady=(4, 14))
        self.event_log = tk.Text(frame, height=6, bg="#111C2D", fg="#C5D8EB",
                                 font=("Consolas", 9), relief="flat",
                                 state="disabled", wrap="word")
        self.event_log.pack(fill="both", padx=9, pady=9)
        self.add_log("Application ready. Press START SIMULATION to begin.")

    # ---------------- UI updates: called only by Tkinter's main thread ----------------
    def add_log(self, message: str) -> None:
        stamp = datetime.now().strftime("%H:%M:%S")
        self.event_log.configure(state="normal")
        self.event_log.insert("end", f"[{stamp}] {message}\n")
        self.event_log.see("end")
        lines = int(self.event_log.index("end-1c").split(".")[0])
        if lines > 250:
            self.event_log.delete("1.0", "51.0")
        self.event_log.configure(state="disabled")

    def update_waiting_room(self, student_ids: tuple[int, ...], capacity: int) -> None:
        for index, character in enumerate(self.characters):
            if index < len(student_ids):
                character.set_student(student_ids[index])
                character.show()
                self.waiting_canvas.itemconfigure(self.empty_labels[index], state="hidden")
            else:
                character.hide()
                self.waiting_canvas.itemconfigure(self.empty_labels[index], state="normal")
        self.waiting_canvas.itemconfigure(
            self.waiting_count_label,
            text=f"Students waiting: {len(student_ids)} / {capacity}")

    def update_faculty(self, state: FacultyState, being_helped: int | None) -> None:
        if state is FacultyState.SLEEPING:
            label, color = "Faculty is sleeping", GOLD
        elif state is FacultyState.AWAKE:
            label, color = "Faculty is awake", GREEN
        elif state is FacultyState.CONSULTING:
            label, color = "Faculty is consulting", GREEN
        elif state is FacultyState.STOPPED:
            label, color = "Faculty stopped", RED
        else:
            label, color = "Faculty is idle", MUTED
        self.office_canvas.itemconfigure(self.faculty_items["status"],
                                         text=label, fill=color)
        current = (f"Currently helping: Student {being_helped}"
                   if being_helped is not None else "No student being helped")
        self.office_canvas.itemconfigure(self.faculty_items["current"], text=current)

    # ---------------- backend integration ----------------
    def start_simulation(self) -> None:
     if self.running or self.stopping or self.closing:
        return

     controller = None
     subscription = None
     statistics = None
     logger = None

     try:
        config = SimulationConfig(num_students=8, waiting_chairs=3)
        controller = SimulationController(config)

        # Each component gets its own event subscription.
        subscription = controller.subscribe("gui")

        statistics = SimulationStatistics(controller)
        logger = SimulationLogger(
            controller,
            path="logs/simulation_log",
            fmt="both"
        )

        # Start collectors BEFORE starting the simulation.
        statistics.start()
        logger.start()
        controller.start()

        self.controller = controller
        self.subscription = subscription
        self.statistics = statistics
        self.logger = logger

        self.running = True
        self.start_button.configure(state="disabled")
        self.stop_button.configure(state="normal")
        self.status_label.configure(text="● RUNNING", fg=GREEN)

        self.add_log("Simulation started.")
        self.add_log("Analytics collection started.")
        self.add_log("CSV and JSONL event logging enabled.")

        self.update_waiting_room((), config.waiting_chairs)

     except Exception as exc:
        self.add_log(f"START ERROR: {type(exc).__name__}: {exc}")

        if logger is not None:
            try:
                logger.stop()
            except Exception:
                pass

        if statistics is not None:
            try:
                statistics.stop()
            except Exception:
                pass

        if subscription is not None:
            subscription.close()

        self.controller = None
        self.subscription = None
        self.statistics = None
        self.logger = None

        self.status_label.configure(text="● ERROR", fg=RED)

    def stop_simulation(self) -> None:
        if not self.running or self.stopping or self.controller is None:
            return
        self.stopping = True
        self.stop_button.configure(state="disabled")
        self.status_label.configure(text="● STOPPING", fg=GOLD)
        self.add_log("Shutdown requested.")
        # controller.stop() joins workers, so run it away from Tkinter's UI thread.
        threading.Thread(target=self._stop_controller, name="gui-stop", daemon=True).start()

    def _stop_controller(self) -> None:
     try:
        if self.controller is not None:
            clean = self.controller.stop()

            if not clean:
                self.stop_errors.put(
                    "Warning: one or more simulation workers did not stop in time."
                )

        # Allow analytics and logger workers to process final events.
        if self.statistics is not None:
            self.statistics.wait_until_finished(timeout=5.0)
            self.statistics.stop(timeout=5.0)

        if self.logger is not None:
            self.logger.wait_until_finished(timeout=5.0)
            self.logger.stop(timeout=5.0)

        if self.statistics is not None and self.statistics.errors:
            self.stop_errors.put("Warning: analytics reported worker errors.")

        if self.logger is not None and self.logger.errors:
            self.stop_errors.put("Warning: logger reported worker errors.")

        self.stop_errors.put("Analytics and logging workers stopped.")

     except Exception as exc:
        self.stop_errors.put(
            f"Shutdown error: {type(exc).__name__}: {exc}"
        )

    def handle_event(self, event) -> None:
        self.add_log(event.message)
        self.update_waiting_room(event.queue_snapshot, event.capacity)
        self.update_faculty(event.faculty_state, event.being_helped)

        if event.event_type is EventType.WORKER_ERROR:
            self.status_label.configure(text="● WORKER ERROR", fg=RED)

        if event.event_type is EventType.SIMULATION_STOPPED:
            self.running = False
            self.stopping = False
            self.start_button.configure(state="disabled" if self.closing else "normal")
            self.stop_button.configure(state="disabled")
            self.status_label.configure(text="● STOPPED", fg=RED)
            self.update_waiting_room((), event.capacity)
            self.update_faculty(FacultyState.STOPPED, None)
            if self.subscription is not None:
                self.subscription.close()
                self.subscription = None

    def update_analytics(self) -> None:
     if self.statistics is None or self.analytics_label is None:
        return

     try:
         summary = self.statistics.get_summary(live=True)
         completed = summary.get("completed_consultations", 0)
         rejected = summary.get("rejected", 0)
         waiting = summary.get("students_still_waiting", 0)
         utilization = summary.get("faculty_utilization", 0)

         self.analytics_label.configure(
            text=(
                f"Completed: {completed}  |  "
                f"Rejected: {rejected}  |  "
                f"Waiting: {waiting}  |  "
                f"Faculty utilization: {utilization}"
            )
        )

     except Exception as exc:
        self.add_log(f"ANALYTICS ERROR: {exc}")



    def poll_events(self) -> None:
        while True:
            try:
                message = self.stop_errors.get_nowait()
            except queue.Empty:
                break
            self.add_log(message)

        if self.subscription is not None:
            for event in self.subscription.drain():
                self.handle_event(event)

        self.update_analytics()

        if self.closing and not self.running and not self.stopping:
            self.root.destroy()
            return
        self.root.after(80, self.poll_events)

    def close_window(self) -> None:
        if self.closing:
            return
        self.closing = True
        if self.running and not self.stopping:
            self.stop_simulation()
        elif not self.running and not self.stopping:
            self.root.destroy()


if __name__ == "__main__":
    root = tk.Tk()
    StudentFacultyGUI(root)
    root.mainloop()
