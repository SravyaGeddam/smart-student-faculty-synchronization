# Internal Event and Module Contract

This document summarizes the boundaries between the project's modules. The detailed API and synchronization invariants are documented in the module docstrings and public classes.

## Ownership boundaries

- **`synchronization.py`** is the single owner of shared office state, the waiting queue, and synchronization primitives.
- **`simulation.py`** owns worker-thread lifecycle and exposes the controller/event subscription interface. It delegates office operations to `OfficeState`.
- **`statistics.py`** is a read-only event consumer. It must not mutate backend office state.
- **`logger.py`** is a read-only event consumer. It must not mutate backend office state.
- **`gui.py`** renders events and sends user start/stop requests; it must not implement a second queue or synchronization mechanism.
- **`animations.py`** contains Tkinter canvas drawing helpers only.

## Subscription lifecycle

1. Construct the controller.
2. Start each event consumer/subscription before starting the controller.
3. Start the controller.
4. Let consumers process events independently.
5. Stop the controller.
6. Wait for consumers to process the terminal event, then stop/close consumers.

Each controller subscription has its own event queue. A consumer must not read another consumer's queue.

## Event-stream expectations

The simulation module documents the event sequence and ordering guarantees. In particular, the start event begins a run and the stopped event terminates the stream. Events from different student threads may interleave; consumers should rely on event fields and documented ordering guarantees rather than assuming a global order for simultaneous independent student actions.

## Change guidelines

- Keep synchronization state changes inside `OfficeState`.
- Keep UI operations on Tkinter's main thread.
- Keep analytics and logging as independent event subscribers.
- Preserve graceful shutdown behavior and the semaphore-balance invariants.
- Update this document and the relevant module docstrings when a public boundary changes.
