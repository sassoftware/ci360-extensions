"""Per-run file logging — V20 `proc printto log=` parity.

The SAS loader writes a log file for every execution under the utility's
`logs/` folder, capturing the full session: every generated statement
(MPRINT) and the SQL sent to the database (SASTRACE). This module gives
the Python port the same artifact.

`setup_run_log(workdir)` attaches a file handler to the `"udm"` logger
hierarchy; everything the pipeline logs under that root lands in
`<workdir>/logs/udm_pipeline_<timestamp>.log`:

  - `udm.cli`         — the CLI's console output (the log is a superset
                        of what the user saw on screen).
  - `udm.loader`      — orchestrator detail: config, per-entity DDL
                        (always, no --show-ddl needed), load modes,
                        warnings, failures.
  - `udm.loader.sql`  — every SQL statement the adapters execute
                        (SASTRACE equivalent).

Library modules log unconditionally via `logging.getLogger("udm...")`;
without `setup_run_log` those records go nowhere (a NullHandler is
attached in `udm_loader/__init__.py`), so direct library use and tests
are unaffected.
"""

from __future__ import annotations

import logging
import time
from itertools import count
from pathlib import Path

from . import __version__

#: Root of the pipeline's logger hierarchy.
LOG_ROOT = "udm"

#: Marker attribute identifying handlers installed by setup_run_log, so a
#: repeated call (tests, long-lived processes) replaces rather than stacks.
_HANDLER_MARK = "_udm_run_log_handler"

_FORMAT = "%(asctime)s %(levelname)-7s %(name)s: %(message)s"


def setup_run_log(workdir: Path, name: str = "udm_pipeline") -> Path:
    """Start a per-run log file under `<workdir>/logs/` and return its path.

    Creates `<workdir>/logs/` if needed. Each log starts with the application
    version. Any handler installed by a prior call is replaced.
    The `"udm"` logger is set to DEBUG; what reaches the file is whatever
    the library logs (INFO for statements/DDL, WARNING/ERROR for problems).
    """
    logs_dir = Path(workdir) / "logs"
    logs_dir.mkdir(parents=True, exist_ok=True)
    stamp = time.strftime("%Y%m%d-%H%M%S")

    root = logging.getLogger(LOG_ROOT)
    root.setLevel(logging.DEBUG)
    for h in list(root.handlers):
        if getattr(h, _HANDLER_MARK, False):
            root.removeHandler(h)
            h.close()

    for index in count():
        suffix = f"_{index}" if index else ""
        path = logs_dir / f"{name}_{stamp}{suffix}.log"
        try:
            handler = logging.FileHandler(path, mode="x", encoding="utf-8")
            break
        except FileExistsError:
            continue

    setattr(handler, _HANDLER_MARK, True)
    handler.setLevel(logging.DEBUG)
    handler.setFormatter(logging.Formatter(_FORMAT))
    handler.handle(logging.LogRecord(
        "udm.cli", logging.INFO, __file__, 0, "%s %s", (name, __version__), None
    ))
    root.addHandler(handler)
    return path
