"""Age-based pruning of downloaded files.

The downloader keeps raw `.csv` / `.csv.gz` files on disk (handy for
debugging and for re-loads). The loader deletes a file once it loads
cleanly, but a download-only workflow has no load phase to trigger that —
so without a retention sweep, `<workdir>/downloads/` grows without bound.

`prune_old_downloads` deletes files older than a cutoff. It's pure and
takes an injectable `now`, so it's deterministically testable.

V20 note: the SAS client deletes each file immediately after a successful
load and keeps no long-lived download cache, so it has no equivalent of
this sweep. We keep files by default for debuggability, which is what
makes an explicit retention knob necessary.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Optional, Tuple


def prune_old_downloads(
    downloads_dir: Path,
    max_age_days: float,
    *,
    now: Optional[datetime] = None,
) -> Tuple[int, int]:
    """Delete `.csv` / `.csv.gz` files under `downloads_dir` older than N days.

    Walks recursively (covers `downloads/<mart>/...`) and removes any data
    file whose mtime is older than `now - max_age_days`. Other files are
    left alone.

    Args:
        downloads_dir: the `<workdir>/downloads` directory.
        max_age_days: age threshold in days. A non-positive value (or None)
            is a no-op — nothing is deleted.
        now: override for "current time" (UTC); defaults to
            `datetime.now(timezone.utc)`. Injected for tests.

    Returns:
        (files_deleted, bytes_freed).
    """
    if not max_age_days or max_age_days <= 0:
        return (0, 0)

    downloads_dir = Path(downloads_dir)
    if not downloads_dir.exists():
        return (0, 0)

    now = now or datetime.now(timezone.utc)
    cutoff = (now - timedelta(days=max_age_days)).timestamp()

    files_deleted = 0
    bytes_freed = 0
    for p in downloads_dir.rglob("*"):
        if not p.is_file() or p.suffix not in (".gz", ".csv"):
            continue
        try:
            st = p.stat()
        except OSError:
            continue
        if st.st_mtime < cutoff:
            size = st.st_size
            try:
                p.unlink()
            except OSError:
                continue
            files_deleted += 1
            bytes_freed += size
    return (files_deleted, bytes_freed)
