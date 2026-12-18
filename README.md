# Smart Student-Faculty Synchronization Simulator

An interactive Python desktop application demonstrating **Operating Systems synchronization and concurrency** through a simulated student-faculty consultation system (the Sleeping Teaching Assistant problem).

Students request help, wait in a bounded FIFO queue, and are served by a faculty member. The application visualizes the simulation, displays live analytics and events, and records runs for later inspection.

## Project status

- **Project type:** Academic Operating Systems project
- **Language:** Python 3.10+
- **Interface:** Tkinter desktop GUI
- **Dependencies:** Python standard library; Tkinter is required
- **Default branch:** `main`

## Features

- Concurrent student workers and a faculty worker.
- Bounded waiting room with FIFO consultation order.
- Mutex and semaphore coordination around shared office state.
- Faculty sleep/wake behavior when the waiting queue becomes empty or receives students.
- Interactive GUI with start/stop controls, office and waiting-room visualization, and a live event log.
- Event-driven analytics for arrivals, rejections, queue activity, waiting time, and faculty utilization.
- CSV and JSON Lines (JSONL) event logging.
- Coordinated worker shutdown and independent event subscriptions.

## Operating Systems concepts

| Concept | Where it appears |
|---|---|
| Multithreading | Student and faculty workers in `simulation.py` |
| Mutual exclusion | Shared office state protected in `synchronization.py` |
| Semaphores | Student/faculty signaling and consultation coordination |
| Bounded buffer / FIFO queue | Limited waiting chairs managed by `OfficeState` |
| Event signaling | Cooperative shutdown and event publication |
| Race-condition handling | Consultation completion and shutdown coordination |

## Repository layout

```text
smart-student-faculty-synchronization/
├── .github/
│   └── workflows/
│       └── tests.yml             # CI: built-in self-tests on Python versions
├── assets/                       # Images and other project assets
├── docs/
│   ├── ARCHITECTURE.md           # System design and module boundaries
│   └── INTERFACE_CONTRACT.md     # Internal event/module contract
├── tests/                        # Reserved for additional automated tests
├── animations.py                 # Tkinter canvas drawings
├── gui.py                        # Desktop interface and event presentation
├── logger.py                     # CSV / JSONL event logger
├── main.py                       # Application entry point
├── requirements.txt              # Runtime dependency note
├── simulation.py                 # Controller, workers, and event bus
├── statistics.py                 # Event-driven analytics
├── synchronization.py            # Shared state and synchronization primitives
└── README.md
```

See [Architecture](docs/ARCHITECTURE.md) for the component relationships and [Interface Contract](docs/INTERFACE_CONTRACT.md) for module ownership and event-consumer lifecycle.

## Getting started

### Prerequisites

- Python 3.10 or later
- Tkinter support in your Python installation
- Git

Check Python:

```bash
python --version
```

On Windows, verify Tkinter:

```powershell
python -m tkinter
```

A small test window should appear. Close it before continuing.

### 1. Clone the repository

```bash
git clone https://github.com/likhitha0101/smart-student-faculty-synchronization.git
cd smart-student-faculty-synchronization
```

### 2. Create and activate a virtual environment (recommended)

**Windows PowerShell**

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```

**macOS / Linux**

```bash
python3 -m venv .venv
source .venv/bin/activate
```

There are currently no third-party Python packages to install. Tkinter is supplied by many Python distributions; on some Linux distributions it is provided by a separate OS package.

### 3. Run the application

```bash
python main.py
```

Use **START SIMULATION** to begin and **STOP SIMULATION** to stop the run.

## Run the self-tests

Run these commands from the repository root:

```bash
python synchronization.py
python simulation.py --selftest
python statistics.py --selftest
python logger.py --selftest
```

The synchronization module runs its test suite when executed directly. The other modules provide the `--selftest` option. The same checks run automatically in GitHub Actions on pushes and pull requests to `main`.

## Simulation logs

The logger supports three formats:

- `csv` — tabular event records suitable for spreadsheet applications.
- `jsonl` — one structured JSON event per line.
- `both` — writes both formats.

The GUI creates the `logs/` directory when logging a run. Generated logs are runtime artifacts and are excluded from Git.

For logger command-line options:

```bash
python logger.py --help
```

## How it works

1. Student workers perform independent activity and periodically request faculty assistance.
2. The synchronization layer checks whether a waiting chair is available.
3. Accepted students enter the bounded FIFO queue; arrivals are rejected when the waiting room is full.
4. The faculty worker is signaled and serves waiting students in queue order.
5. Consultation completion or shutdown wakes the relevant worker safely.
6. The controller publishes events to independent GUI, analytics, and logging subscribers.

## Module responsibilities

| File | Responsibility |
|---|---|
| `main.py` | Creates the Tkinter root window and launches the application |
| `gui.py` | Displays controls, office state, analytics, and live events |
| `animations.py` | Draws student and faculty characters |
| `synchronization.py` | Owns the queue, office state, locks, semaphores, and shutdown protocol |
| `simulation.py` | Coordinates worker threads, controller lifecycle, and event publication |
| `statistics.py` | Calculates analytics from simulation events |
| `logger.py` | Writes event records to CSV and/or JSONL |

## Troubleshooting

| Problem | What to check |
|---|---|
| GUI does not open | Run `python main.py` from the repository root and inspect the terminal error |
| Tkinter is unavailable | Verify with `python -m tkinter` and install the Tkinter package for your Python distribution |
| Log files are missing | Start a simulation and check the generated `logs/` directory |
| A self-test fails | Run that module's self-test directly and inspect the reported exception |

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for the branch, validation, and pull-request guidelines.

---

**Academic project — Operating Systems**  
Built to demonstrate synchronization, concurrency, and event-driven simulation through an interactive desktop application.
