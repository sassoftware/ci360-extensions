"""UDM → relational-database loader.

A Python reimplementation of the V20 SAS UDM loader
(https://github.com/sassoftware/ci360-extensions/tree/main/code/ci360-udm-db-loader).

Load logic (per table):
- Apply partitioned-flag rules (see `classify`) to determine load mode.
- Partitioned + has PK → MERGE-via-staging upsert.
- Otherwise → TRUNCATE + APPEND.

Per-DB SQL dialect lives in the `adapters` subpackage. Postgres is the
reference implementation; Redshift extends it with COPY-from-S3 bulk load
and DISTSTYLE/SORTKEY DDL.
"""

__version__ = "0.2.0"

# The pipeline logs under the "udm" hierarchy (see runlog.py). A NullHandler
# keeps library use quiet (no logging.lastResort stderr spew) until a caller
# opts in — the CLI does, via runlog.setup_run_log().
import logging as _logging

_logging.getLogger("udm").addHandler(_logging.NullHandler())
