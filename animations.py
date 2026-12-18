
"""Frontend-only Canvas drawings for the student/faculty simulator.

This module contains no simulation threads, synchronization, statistics, or logging.
The GUI owns all calls to these drawing helpers on Tkinter's main thread.
"""
from __future__ import annotations

import tkinter as tk


OUTFITS = ("#F39C12", "#9B59B6", "#27AE60", "#2980B9", "#E76F51", "#16A085")
SKIN_TONES = ("#F2C49B", "#DDA77E", "#F5D0A9", "#C98F69", "#E8B995")
HAIR_TONES = ("#38251C", "#241B18", "#4A3025", "#171717", "#654321")


class StudentCharacter:
    """A reusable cartoon student that can be shown, hidden, and repositioned."""

    def __init__(self, canvas: tk.Canvas, x: int, y: int) -> None:
        self.canvas = canvas
        self.x = x
        self.y = y
        self.student_id: int | None = None
        self.items: list[int] = []
        self.id_label: int | None = None
        self._draw()
        self.hide()

    def _draw(self) -> None:
        c, x, y = self.canvas, self.x, self.y
        # Head and hair
        self.items.append(c.create_oval(x-21, y-68, x+21, y-26,
                                        fill="#F2C49B", outline="#30251F", width=2))
        self.items.append(c.create_oval(x-22, y-73, x+22, y-45,
                                        fill="#38251C", outline="#30251F"))
        # Eyes and smile
        self.items.append(c.create_oval(x-10, y-53, x-5, y-47, fill="#202020", outline=""))
        self.items.append(c.create_oval(x+5, y-53, x+10, y-47, fill="#202020", outline=""))
        self.items.append(c.create_arc(x-9, y-47, x+9, y-33, start=200, extent=140,
                                       style="arc", outline="#8A3D35", width=2))
        # Torso
        self.body = c.create_polygon(x-22, y-23, x+22, y-23, x+28, y+22,
                                     x-28, y+22, fill="#2980B9",
                                     outline="#26384E", width=2)
        self.items.append(self.body)
        # Arms, legs and shoes
        self.items.append(c.create_line(x-18, y-14, x-32, y+12, fill="#F2C49B",
                                        width=8, capstyle=tk.ROUND))
        self.items.append(c.create_line(x+18, y-14, x+32, y+12, fill="#F2C49B",
                                        width=8, capstyle=tk.ROUND))
        self.items.append(c.create_line(x-11, y+21, x-15, y+43, fill="#273B59",
                                        width=9, capstyle=tk.ROUND))
        self.items.append(c.create_line(x+11, y+21, x+15, y+43, fill="#273B59",
                                        width=9, capstyle=tk.ROUND))
        self.items.append(c.create_oval(x-27, y+39, x-5, y+50, fill="white",
                                        outline="#26384E"))
        self.items.append(c.create_oval(x+5, y+39, x+27, y+50, fill="white",
                                        outline="#26384E"))
        self.id_label = c.create_text(x, y+63, text="", fill="white",
                                      font=("Segoe UI", 8, "bold"))
        self.items.append(self.id_label)

    def set_student(self, student_id: int) -> None:
        """Assign a real backend student ID and use a consistent outfit."""
        self.student_id = student_id
        outfit = OUTFITS[student_id % len(OUTFITS)]
        skin = SKIN_TONES[student_id % len(SKIN_TONES)]
        hair = HAIR_TONES[student_id % len(HAIR_TONES)]
        self.canvas.itemconfigure(self.body, fill=outfit)
        self.canvas.itemconfigure(self.items[0], fill=skin)
        self.canvas.itemconfigure(self.items[1], fill=hair)
        self.canvas.itemconfigure(self.items[5], fill=skin)
        self.canvas.itemconfigure(self.items[6], fill=skin)
        self.canvas.itemconfigure(self.id_label, text=f"Student {student_id}")

    def show(self) -> None:
        for item in self.items:
            self.canvas.itemconfigure(item, state="normal")

    def hide(self) -> None:
        for item in self.items:
            self.canvas.itemconfigure(item, state="hidden")

    def move_to(self, x: int, y: int) -> None:
        dx, dy = x - self.x, y - self.y
        for item in self.items:
            self.canvas.move(item, dx, dy)
        self.x, self.y = x, y


def draw_faculty(canvas: tk.Canvas, center_x: int = 300) -> dict[str, int]:
    """Draw the faculty member and desk; return IDs for dynamic text labels."""
    canvas.create_text(center_x, 30, text="FACULTY OFFICE", fill="#AFC4DD",
                       font=("Segoe UI", 13, "bold"))
    canvas.create_oval(center_x-38, 55, center_x+38, 130,
                       fill="#DDA77E", outline="#30251F", width=2)
    canvas.create_oval(center_x-40, 50, center_x+40, 83,
                       fill="#30251F", outline="#30251F")
    canvas.create_oval(center_x-15, 88, center_x-8, 96, fill="#202020", outline="")
    canvas.create_oval(center_x+8, 88, center_x+15, 96, fill="#202020", outline="")
    canvas.create_arc(center_x-12, 98, center_x+12, 116, start=200, extent=140,
                      style="arc", outline="#8A3D35", width=2)
    canvas.create_polygon(center_x-48, 135, center_x+48, 135,
                          center_x+64, 200, center_x-64, 200,
                          fill="#287A70", outline="#1B514B", width=2)
    canvas.create_rectangle(center_x-125, 205, center_x+125, 260,
                            fill="#795548", outline="#5D4037", width=2)
    canvas.create_text(center_x, 232, text="FACULTY DESK", fill="white",
                       font=("Segoe UI", 11, "bold"))
    status = canvas.create_text(center_x, 295, text="Faculty is idle",
                                fill="#F0C674", font=("Segoe UI", 11, "bold"))
    current = canvas.create_text(center_x, 330, text="No student being helped",
                                 fill="white", font=("Segoe UI", 10, "bold"))
    return {"status": status, "current": current}

