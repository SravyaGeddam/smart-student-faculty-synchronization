"""Frontend application entry point. Run: python main.py"""
import tkinter as tk
from gui import StudentFacultyGUI


def main() -> None:
    root = tk.Tk()
    StudentFacultyGUI(root)
    root.mainloop()


if __name__ == "__main__":
    main()
