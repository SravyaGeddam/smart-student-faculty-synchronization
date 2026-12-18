# Contributing

Thank you for helping improve the Smart Student-Faculty Synchronization Simulator.

## Before making changes

1. Create a feature branch from the latest `main`.
2. Keep changes focused and explain the reason for them.
3. Preserve the module boundaries described in [Architecture](docs/ARCHITECTURE.md).
4. Do not commit virtual environments, generated logs, editor files, or local secrets.

## Local setup

The project currently uses Python's standard library and Tkinter; there are no third-party runtime dependencies listed.

```bash
python --version
python main.py
```

On Windows, verify that Tkinter is available with:

```powershell
python -m tkinter
```

## Validation

Run all built-in self-tests before opening a pull request:

```bash
python synchronization.py
python simulation.py --selftest
python statistics.py --selftest
python logger.py --selftest
```

The synchronization module runs its built-in tests when invoked directly. The other modules accept the `--selftest` option.

## Pull requests

A good pull request should include:

- A clear summary of the change and its motivation.
- The relevant test commands and their results.
- Screenshots or a short recording for visible GUI changes, when useful.
- Notes about any changes to event contracts, synchronization behavior, or log formats.

Avoid mixing unrelated refactoring with functional changes. Never change synchronization invariants without adding or updating tests that cover the affected behavior.
