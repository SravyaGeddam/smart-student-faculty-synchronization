# Architecture

## System overview

The application is divided into four cooperating layers. The synchronization layer owns shared office state; the simulation layer runs worker threads and publishes events; analytics and logging consume independent event subscriptions; and the Tkinter frontend presents the state to the user.

```text
                    +----------------------+
                    |       main.py        |
                    |   Tkinter launcher   |
                    +----------+-----------+
                               |
                    +----------v-----------+
                    |        gui.py        |
                    | controls + display  |
                    +----------+-----------+
                               |
                    +----------v-----------+
                    |     simulation.py    |
                    | controller + workers |
                    | event bus             |
                    +-----+-----------+----+
                          |           |
              +-----------v--+     +--v----------------+
              |synchronization|     | Event subscribers |
              |    .py        |     +----+----------+---+
              | OfficeState   |          |          |
              +---------------+    +-----v---+  +---v------+
                                   |statistics|  | logger   |
                                   |   .py    |  |   .py    |
                                   +----------+  +----------+
```

## Module responsibilities

| Module | Responsibility |
|---|---|
| `main.py` | Creates the Tkinter root window and starts the GUI event loop |
| `gui.py` | Presents controls, the office/waiting-room visualization, analytics, and event log |
| `animations.py` | Draws and updates student and faculty canvas elements |
| `synchronization.py` | Owns the bounded FIFO queue, shared office state, locks, semaphores, and shutdown signaling |
| `simulation.py` | Creates student/faculty workers, controls a simulation run, and broadcasts immutable events |
| `statistics.py` | Consumes events and calculates counts, queue metrics, waiting times, and faculty utilization |
| `logger.py` | Consumes events and writes CSV and/or JSON Lines records |

## Synchronization model

- A `threading.Lock` protects the shared waiting queue and office state.
- A faculty semaphore signals that an accepted student is waiting.
- Per-student semaphores signal when a student is called and when a consultation is resolved.
- A shutdown event coordinates cooperative termination.
- A bounded `collections.deque` preserves first-in, first-out service order.

The synchronization module documents the semaphore accounting and shutdown-versus-completion race rules in detail. Do not add a second queue or an independent lock in a consumer module; use the public `OfficeState` API through the simulation controller.

## Event flow

The controller publishes an ordered event stream. Each subscriber receives its own queue, so the GUI, analytics collector, and logger can process the same events independently without consuming one another's messages.

Subscribe consumers before starting the controller so they receive the beginning of the run. The stop event marks the end of the stream.

## Runtime data

Simulation logs are generated at runtime under `logs/` and are intentionally excluded from version control. The logger supports CSV, JSONL, or both formats.
