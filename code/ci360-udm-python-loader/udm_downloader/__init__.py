"""UDM Downloader — Python port of ci360-download-client-sas.

Stateful, idempotent downloader for the CI360 Discover Service.
Mirrors V20's two-tool architecture: this package handles the
fetch + bookkeeping; lib.udm_loader handles the warehouse load.

Reference (paragraph 1 of every module): V20 SAS macros at
github.com/sassoftware/ci360-download-client-sas/macros/. When the
two diverge, the divergence is called out in a comment and (if
non-obvious) recorded in specs/udm-downloader-decisions-to-confirm.md.

Public surface (stable):
    config.WorkdirConfig, config.resolve_workdir
    state.StateDB
    filenames.compute_datekey, filenames.download_filename

Everything else is internal until it stabilizes.
"""

from __future__ import annotations
