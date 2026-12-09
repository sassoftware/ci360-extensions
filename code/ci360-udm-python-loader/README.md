# UDM Loader (Python port)

A Python reimplementation of two SAS tools combined into one CLI:
[ci360-udm-db-loader](https://github.com/sassoftware/ci360-extensions/tree/main/code/ci360-udm-db-loader)
(the warehouse loader) and
[ci360-download-client-sas](https://github.com/sassoftware/ci360-download-client-sas)
(the CI360 Discover Service downloader).

Pulls UDM data from the CI360 Discover Service and loads it into Amazon
Redshift (or Postgres): incremental download with reset support, then a
warehouse load — detail/event tables merge by primary key, snapshot
tables reload in full.

The tool supports **UDM schema version 20 and later** out of the box: table
definitions *and* primary keys come from the schema JSON the Discover Service
publishes (each column's `primary_key` flag, present from version 20). Set
`UDM_SCHEMA_VERSION` to the version you want. An older schema works if you
supply a custom schema bundle that adds the `primary_key` flags — see
[Custom schema bundles](#custom-schema-bundles).

See [CHANGELOG.md](CHANGELOG.md) for customer-visible release notes and
upgrade guidance.

## Application versions

Run `python3 udm_pipeline.py --version` (`python` on Windows) to see the
installed application version without credentials or network access. This
is separate from the data schema selected by `UDM_SCHEMA_VERSION`.

For customer installs, use the GitLab source archive for a release tag such
as `v0.2.0`, not the moving `main` branch. To cut a release, update
`udm_loader/__init__.py` and `CHANGELOG.md`, then tag the release commit on
`main` and push the tag. Use the next patch number for fixes (e.g. `v0.2.1`)
and the next minor number for features (e.g. `v0.3.0`). Never move a
published release tag.

---

## Prerequisites

- **Python 3.9 or newer** (older Python is not supported)
- **Network access** to your CI360 gateway host and (for S3 presigned
  download URLs) to AWS S3
- **A target Redshift cluster** (or Postgres instance) with credentials
  that can `CREATE TABLE` and `INSERT` in the schema you'll load into
- **CI360 tenant credentials**: tenant UUID + access-point secret +
  gateway host (from your CI360 admin)

---

## Setup

> **`python` vs `python3`:** On macOS/Linux the interpreter is usually
> `python3`. On Windows it's usually `python` — and typing `python3` there
> may pop open the Microsoft Store instead of running Python. Use whichever
> name works on your machine; every command below is shown for both.

1. **Clone this repository**, then `cd` into it:

   ```
   git clone https://gitlab.sas.com/brmckn/ci360-udm-python-loader.git
   cd ci360-udm-python-loader
   ```

2. **(Recommended) Create and activate a virtual environment** so
   dependencies stay isolated:

   **macOS / Linux:**
   ```bash
   python3 -m venv .venv
   source .venv/bin/activate
   ```

   **Windows (PowerShell or cmd):**
   ```bat
   python -m venv .venv
   .venv\Scripts\activate
   ```

   (There is no `source` command on Windows — that's expected. If you skip
   the virtual environment entirely, the tool still runs; dependencies just
   install into your global Python.)

3. **Install dependencies:**

   ```
   pip install -r requirements.txt
   ```

4. **Copy `.env.example` to `.env`** and fill in your values:

   - macOS / Linux: `cp .env.example .env`
   - Windows: `copy .env.example .env`

   > **macOS — can't see the file?** `.env` and `.env.example` start with a
   > dot, so Finder hides them by default. In Finder, press
   > **Shift + Command + .** (period) to toggle hidden files on and off. (In
   > the Terminal they're always visible with `ls -a`, and the `cp` command
   > above works either way.)

   At minimum you need:
   - `CI360_TENANT_ID`, `CI360_ACCESS_POINT_SECRET`, `CI360_GATEWAY_HOST`
   - `UDM_SCHEMA_VERSION` (e.g. `20`)
   - The `REDSHIFT_*` block (or `POSTGRES_*` if loading to Postgres)

   Treat `.env` as a credential — do not check it into source control.

---

## Where data lives (the workdir)

The pipeline maintains a single **workdir** that holds:

```
<workdir>/
├── downloads/<mart>/    gzipped data files from Discover Service
├── schema/              schema sidecar, udm_v<N>.json (all marts, one per schema version)
├── state.db             SQLite download history (drives incremental + resets)
└── logs/                per-run logs
```

**Default location:** `./udm_data` (created in whatever directory you
run the command from).

**To put it elsewhere** (recommended for production — pick a dedicated
data volume), either:

- Set `UDM_WORKDIR=/path/to/data` in your `.env`, or
- Pass `--workdir /path/to/data` on every command.

The same workdir is used by both download and load phases, so they
share state automatically.

---

## Running

The `udm_pipeline.py` CLI has three phase flags: `--download`, `--load`, and
`--ddl`. Download and load can run independently or in sequence. `--ddl` is
the only phase that creates tables: run it once per mart before the first
load, and again after a schema change. A load never creates or alters a table;
it checks each table against the schema first (see
[Load pre-flight checks](#load-pre-flight-checks)).

> The examples below use `python3`. On Windows, use `python` instead
> (see the note in [Setup](#setup)).

```bash
# Once, before the first load: create every table in the mart.
python3 udm_pipeline.py detail --ddl --target redshift

# Report tables that are missing or differ from the schema; changes nothing.
python3 udm_pipeline.py detail --ddl --check --target redshift

# Download only — pull fresh data from CI360 into the workdir.
python3 udm_pipeline.py detail --download

# Load only — read files from the workdir, upsert into the warehouse.
python3 udm_pipeline.py detail --load --target redshift

# Both, in sequence (the typical scheduled-job pattern).
python3 udm_pipeline.py detail --download --load --target redshift

# Snapshot mart (identity + md_* metadata). Full reload.
python3 udm_pipeline.py snapshot --download --load --target redshift

# PLAN tables are a separate snapshot slice — pass --category PLAN.
python3 udm_pipeline.py snapshot --download --load --category PLAN --target redshift

# First-run with an explicit date range. On subsequent runs the pipeline
# resumes from where it left off (read from state.db); --start is ignored.
python3 udm_pipeline.py detail --download \
    --start 2026-04-01T00:00:00Z --end 2026-05-01T00:00:00Z
```

### Useful flags

| Flag | Purpose |
|---|---|
| `--target {redshift,postgres}` | Pick the warehouse. Usually set once as `UDM_TARGET` in `.env`; this flag overrides it. Defaults to `$UDM_TARGET`, else redshift. |
| `--workdir PATH` | Override `$UDM_WORKDIR`. |
| `--schema-dir PATH` | Use a custom loader schema bundle instead of `<workdir>/schema`. Overrides `$UDM_SCHEMA_DIR`. See [Custom schema bundles](#custom-schema-bundles). |
| `--start ISO`, `--end ISO` | Date-range bounds. Used on the first run, and to define the window when `--reload` is set. Ordinary incremental runs resume from saved state and ignore these. |
| `--reload` | Re-download the explicit `--start`/`--end` window, ignoring saved download state. Requires `--download` and `--start`. See [Re-downloading a past window](#re-downloading-a-past-window). |
| `--tables T1,T2` | Restrict the run to specific tables (case-insensitive). Applies to both download and load. See [Selecting specific tables](#selecting-specific-tables). |
| `--exclude-tables T1,T2` | Download and load everything in scope except the named tables. Case-insensitive; applied after `--tables`. |
| `--category C` | Choose which slice of a mart to pull. Defaults: detail→`all`, snapshot→`all`. On the `snapshot` mart, `--category PLAN` pulls the planning_* tables and `--category cdm` pulls CDM metadata. See [Marts, categories, and what gets pulled](#marts-categories-and-what-gets-pulled). |
| `--no-resets` | Skip the reset pass. The reset pass re-pulls hours the CI360 server has *restated* since you last downloaded them; it runs before each download and is independent of incremental resume. |
| `--day-offset N` | How many days back the reset pass looks for restated hours (default 60). |
| `--sub-hourly-minutes N` | Partition width 1-60 (default 60 = hourly). |
| `--code CODE` | Test-mode code (e.g. `PH4TESTMODE`). |
| `--ddl` | Create every missing table in the selected mart from the selected schema source, compare existing tables with the schema, then exit without loading rows or deleting files. The only phase that creates tables. Supports Redshift and Postgres. |
| `--check` | With `--ddl`: report tables that are missing or differ from the schema, without creating or changing anything. |
| `--rebuild` | With `--ddl`: DROP + recreate every selected table (their rows are lost). Not allowed with `--load`. |
| `--reject-overlength` | Write rows with a value longer than its column allows to `<workdir>/rejects/<entity>_overlength.csv` and load the rest, instead of failing the table (also via `UDM_REJECT_OVERLENGTH=1`). See [Load pre-flight checks](#load-pre-flight-checks). |
| `--ignore-extra-fields` | Drop extra fields that contain data (beyond the columns the schema defines), load the schema's columns and log a warning, instead of failing the table (also via `UDM_IGNORE_EXTRA_FIELDS=1`). The extra values are not loaded. See [Load pre-flight checks](#load-pre-flight-checks). |
| `--show-ddl` | Print each table's `CREATE TABLE` statement (the definition a load checks the table against). |
| `--keep-files` | Keep downloaded files after a successful load. By default each table's files are deleted once it loads cleanly. See [File cleanup and retention](#file-cleanup-and-retention). |
| `--max-age-days N` | After the run, delete downloaded files older than N days. Default 0 (disabled). See [File cleanup and retention](#file-cleanup-and-retention). |
| `--save-null-pk-rejects` | Write detail rows excluded for a NULL primary-key value to `<workdir>/rejects/<entity>_nullpk.csv` instead of dropping them silently (also via `UDM_SAVE_NULL_PK_REJECTS=1`). See [Primary keys and dropped rows](#primary-keys-and-dropped-rows). |

Run `python3 udm_pipeline.py -h` to see the full list.

### DDL-only initial run

Use `--ddl` to create the complete selected mart before loading any data:

```bash
python3 udm_pipeline.py detail --ddl --target postgres
python3 udm_pipeline.py snapshot --ddl --target redshift
```

The command reads the selected schema sidecars, creates every table belonging
to that mart (including tables with no current data files), and exits. It does
not insert, merge, truncate, reject, or delete data. Tables that already exist
are compared with the schema, and any difference is reported as a failure (exit
code 1). On Postgres, a column left `NOT NULL` by a key that no longer applies
is made nullable here; that is the only change `--ddl` makes to an existing
table. `--ddl --rebuild` drops and recreates the selected mart's tables;
without `--rebuild`, creation is idempotent.

Add `--check` to compare without creating or changing anything, for example
before an upgrade or to look for drift between environments:

```bash
python3 udm_pipeline.py detail --ddl --check --target redshift
```

Snapshot slices remain selectable with `--category`, such as
`snapshot --ddl --category PLAN`.

### Load pre-flight checks

A load never runs `CREATE`, `ALTER` or `DROP` against a warehouse table. Before
any `TRUNCATE` or insert, it checks each table and **fails that table, keeping
its files**, when:

- **The table doesn't exist.** The error names the `--ddl` command to run.
- **Its columns differ from the schema** in name, order, type or nullability.
  The error lists each difference, for example
  `carrier_name: schema VARCHAR(36), table VARCHAR(54)`.
- **Data rows have extra fields with data** beyond the columns the schema
  defines. The error quotes the file, line and extra values. Extra fields that
  are empty in every row (a stray trailing delimiter, seen on
  `md_business_context`) are ignored with a warning naming the table, the
  schema's column count and the file's field count.

  CI360 can start sending new trailing fields before the schema describes
  them (seen on `email_send`). To keep loading in that case, add
  `--ignore-extra-fields` (or set `UDM_IGNORE_EXTRA_FIELDS=1`): the extra
  fields are dropped, the schema's columns load, and a warning quotes the first
  affected row. The extra values are not loaded. The option assumes the
  extras are new columns *appended* at the end: if a field were ever inserted
  mid-row, or a value contained a stray `\x01` delimiter, the columns after it
  would load misaligned with no error. So treat the warning as a prompt to
  update the schema (a newer downloaded sidecar, or a custom schema bundle),
  then drop the option.
- **A value is longer than its column allows.** The error names the column,
  its declared width and the longest value's width, and the file and line
  where it first occurs. Widths are measured the way the target counts them:
  characters on Postgres, UTF-8 bytes on Redshift. Add `--reject-overlength`
  to load the other rows and write the long ones to
  `<workdir>/rejects/<entity>_overlength.csv` instead.

Other tables in the run still load, and the run exits with code 1.

---

## Marts, categories, and what gets pulled

The first positional argument is the **mart** — the top-level family of
tables to operate on. Pick the mart for the data you want:

| Mart (positional) | Description | Load behavior |
|---|---|---|
| `detail` | Hourly event data — page views, sessions, etc. | Merge by primary key (metadata tables full-reload). |
| `cdm` | Customer Data Model tables. | Mostly full-reload; history tables merge by primary key. |
| `dbtReport` | Pre-aggregated DBT reports. | Merge by primary key. |
| `snapshot` | Identity tables and `md_*` metadata (full-state pulls). PLAN and CDM metadata are separate slices of this mart — see `--category` below. | Full reload (TRUNCATE + insert). |

Each mart is a separate run. For example, CDM tables come from the `cdm`
mart, **not** from a flag on the `detail` mart:

```bash
python3 udm_pipeline.py detail --download --load   # event detail tables
python3 udm_pipeline.py cdm    --download --load   # CDM tables
python3 udm_pipeline.py snapshot --download --load # identity + md_* metadata
```

**The `snapshot` mart has more than one slice, selected by `--category`.**
A plain `snapshot --download` uses the default `category=all`, which returns
the identity tables and all `md_*` metadata. The **PLAN** tables
(`planning_*`) and the **CDM metadata** live behind the same endpoint under
different categories, so they each need their own run:

```bash
python3 udm_pipeline.py snapshot --download --load                  # identity + md_* (category=all)
python3 udm_pipeline.py snapshot --download --load --category PLAN   # planning_* tables
python3 udm_pipeline.py snapshot --download --load --category cdm    # CDM metadata
```

On the `detail` mart, `--category` instead *narrows* the pull to specific
event categories (e.g. `discover`); your CI360 administrator can confirm
which categories your tenant exposes.

```bash
# Only the 'discover' category of the detail mart:
python3 udm_pipeline.py detail --download --category discover
```

> **Heads-up on partial detail pulls.** On an *incremental* `detail` run, a
> `--category`, `--tables`, or `--exclude-tables` filter downloads only the subset you
> asked for, but the hours it walks are then marked complete for the **whole**
> mart. The categories/tables you did *not* request won't auto-backfill for
> those hours on later runs, because the resume point has moved past them. The
> tool prints a warning when this happens. To pull the rest, re-run that window
> explicitly with `--reload --start <ts>` (see
> [Re-downloading a past window](#re-downloading-a-past-window)). This does not
> apply to `snapshot`, which is always a full pull.

Re-runs are idempotent: the same hour reloaded twice produces the same
table contents.

## Selecting specific tables

Use `--tables` to restrict a run to one or more tables by name
(case-insensitive; matches the entity names like `PAGE_DETAILS`). It
applies to **both** download and load:

```bash
# Pull and load only two tables:
python3 udm_pipeline.py detail --download --load \
    --tables PAGE_DETAILS,SESSION_DETAILS
```

Use `--exclude-tables` for the inverse: process everything in the selected mart
except the named tables.

```bash
# Pull and load all detail tables except two:
python3 udm_pipeline.py detail --download --load \
    --exclude-tables ORDER_DETAILS,RESPONSE_HISTORY
```

Both options can be combined. The loader applies `--tables` first and then
subtracts `--exclude-tables`, so exclusion wins when a table appears in both.
The same filters apply to ordinary downloads, reset re-downloads, and warehouse
loads.

> **Watermark caveat (incremental runs):** the downloader tracks how far
> it has progressed per mart. If you use `--tables` or `--exclude-tables` on a *normal
> incremental* download, the hours it fetches are still marked complete —
> so the tables you *didn't* select won't be back-filled for those hours
> on a later run. The tool prints a warning when this happens. To safely
> pull specific tables for a past period, combine `--tables` with
> `--reload` (below), which doesn't disturb the incremental watermark.

## Re-downloading a past window

Ordinary runs resume from where they left off. To **re-pull a specific
historical window** — e.g. after fixing a load error or to back-fill —
use `--reload` with an explicit `--start`/`--end`:

```bash
# Re-download one day of detail data, ignoring saved state:
python3 udm_pipeline.py detail --download --reload \
    --start 2026-04-07T00:00:00Z --end 2026-04-08T00:00:00Z

# Re-pull just one table for that window, then re-load it:
python3 udm_pipeline.py detail --download --reload \
    --start 2026-04-07T00:00:00Z --end 2026-04-08T00:00:00Z \
    --tables PAGE_DETAILS
python3 udm_pipeline.py detail --load --tables PAGE_DETAILS
```

`--reload` re-downloads (overwriting the files for that window) and the
load step replaces those rows cleanly via the primary-key merge. Tables
without a primary key (no column flagged `primary_key` in the schema, such as
`page_details_ext`) are appended instead, so re-loading a window they already
contain duplicates those rows; delete that window from the table first. `--reload` requires `--start`; it has no effect
on the `snapshot` mart (which is always a full pull).

## File cleanup and retention

Downloaded files live under `<workdir>/downloads/<mart>/`. By default,
**each table's files are deleted once it has loaded cleanly** (a file that
survives a load run is therefore a signal that that table's load failed —
check the log). To keep files after loading, pass `--keep-files`:

```bash
python3 udm_pipeline.py detail --download --load --keep-files
```

If you run **download-only** (no `--load`), nothing triggers that
post-load cleanup, so files accumulate. Use `--max-age-days N` to prune
files older than N days from the workdir at the end of a run:

```bash
# Download, then delete anything in the workdir older than 7 days:
python3 udm_pipeline.py detail --download --max-age-days 7
```

---

## Primary keys and dropped rows

Detail tables load via a **merge** keyed on each table's primary key. Both
the table definition and the key come from one place, the **schema JSON**:
the sidecar the downloader saves under `<workdir>/schema/`, or a custom schema
bundle. Each column descriptor carries a `primary_key` flag (UDM schema
version 20 and later); the columns flagged `true` form the table's key. There
is no separate key catalog — the `METADATA_TABLE.csv` file used by the SAS
loader and by earlier versions of this tool has been retired, and the keys in
CI360's schema JSON are trusted as published.

If CI360's key for a table looks wrong, override it temporarily in a custom
schema bundle (below) and report it to SAS Technical Support so the schema can
be fixed.

The key is a loader concept, not a database constraint. Matching the SAS
loader, the DDL never emits a `PRIMARY KEY` constraint; key columns are only
declared `NOT NULL`. So a table with no `PRIMARY KEY` in the database may
still be loaded by key. The load log names the key each table uses and the
schema it came from.

**Schema 20 or later required for keyed tables.** If a partitioned table's
schema JSON has no `primary_key` field at all (an older schema), the run stops
before touching the database and explains how to add the flags with a custom
schema bundle. Snapshot tables are fully reloaded and need no key.

**Tables without a primary key.** A partitioned table whose schema flags no
column as `primary_key` (for example `page_details_ext` or `response_history`
in schema 21) loads in **append** mode (`append, no PK` on the console): every
row is inserted, including exact duplicates and rows with NULLs, with no
deduplication or conflict check. Append mode can't tell a re-sent row from a
new one, so re-loading data already in the table (a `--reload` window or reset
covering loaded hours) inserts it again.

**When a table's key changes.** Key columns are created `NOT NULL`, so a table
built under an earlier key has `NOT NULL` on the wrong columns, and loads fail
their pre-flight check until it's fixed. This happens when upgrading from a
version that used `METADATA_TABLE.csv`, whose keys differ from CI360's for
some tables (for example `session_details` was keyed on `session_id`; CI360's
schema keys it on `event_id`). Run `--ddl --check` to list affected tables.
On Postgres, `--ddl` fixes them in place: it drops `NOT NULL` from old key
columns and adds it to new ones (adding fails, and is reported, if a new key
column already holds NULLs). Redshift can't change `NOT NULL` on an existing
column, so `--ddl` reports the difference; recreate the table with
`python3 udm_pipeline.py detail --ddl --rebuild --tables <table>`, which drops
its existing rows.

### Custom schema bundles

Use a custom schema bundle when the downloaded schema needs an
operator-reviewed correction — a column definition, or a primary key — or to
use a schema older than version 20. Point the load phase at a directory with
one or more Discover sidecar JSON files:

```
<custom-schema-dir>/
└── udm_v22.json
```

The JSON files use the same format and recognized names as downloaded
sidecars: `<name>_v<N>.json` (the downloader writes `udm_v<N>.json`) or
`*_schema.json`. They are authoritative when
the bundle is selected and are not merged with `<workdir>/schema`.

Select the bundle with either:

```bash
python3 udm_pipeline.py detail --load --schema-dir /path/to/custom-schema
python3 udm_pipeline.py detail --ddl --schema-dir /path/to/custom-schema
```

or set `UDM_SCHEMA_DIR=/path/to/custom-schema` in `.env`. An explicit
`--schema-dir` wins over the environment variable. With neither setting, the
loader uses the downloaded sidecars under `<workdir>/schema`.
Use the same bundle for the DDL and load phases that target a given set of
tables.

To change a primary key, copy the downloaded schema JSON into the bundle and
edit the `primary_key` value of that table's columns: `true` for each key
column, `false` for the rest. Setting every column of a partitioned table to
`false` makes it keyless (append mode). For example, these descriptors key
`order_details` on `event_id`:

```json
{"table_name": "order_details", "column_name": "event_id", "column_sequence": 1,
 "column_type": "varchar(36)", "primary_key": true, ...},
{"table_name": "order_details", "column_name": "detail_id", "column_sequence": 2,
 "column_type": "varchar(32)", "primary_key": false, ...}
```

For a schema older than version 20, add `"primary_key": true` or `false` to
every column of the partitioned tables you load. After changing a key, run
`--ddl` (and `--ddl --check`) so the table's `NOT NULL` columns match.

The loader validates the bundle before opening a database connection. A
selected table missing from the custom sidecars, a malformed matching JSON
file, a `primary_key` value other than true/false, or a partitioned table with
no `primary_key` information fails the run without changing the database.
Versioned filenames such as `udm_v22.json` must agree with each other and
with `UDM_SCHEMA_VERSION`; use `*_schema.json` only when the source format has
no versioned filename.

`METADATA_TABLE.csv` and `loader_patches.json` are no longer supported. If
either remains in the schema directory (or `loader_patches.json` in the
workdir), the loader stops with migration instructions rather than ignoring
it.

With a non-empty key, those columns become `NOT NULL`, source rows are
deduplicated by that key, and incremental loads use keyed merge behavior.
Amazon Redshift does not provide conventional secondary indexes, so this does
not execute arbitrary `CREATE INDEX` SQL. An incorrect key can drop NULL-key
rows or produce primary-key conflict errors.

Matching the SAS loader, **a row whose primary key has a NULL in any
component is excluded from the load** — such a row can't be uniquely keyed
or de-duplicated. By default those rows are dropped and a per-table
`WARN: N row(s) dropped for NULL primary key` is logged.

That's correct for most tables, but a composite key (for example one you
set in a custom schema bundle) can legitimately carry a NULL in one component
— a product view with no `product_sku`, say — so you can lose real events
without realizing it. To see exactly what is being excluded, add
`--save-null-pk-rejects` (or set `UDM_SAVE_NULL_PK_REJECTS=1`):

```bash
python3 udm_pipeline.py detail --download --load --save-null-pk-rejects
```

The excluded rows are written in full to
`<workdir>/rejects/<entity>_nullpk.csv` — one file per affected table,
overwritten each run. The warehouse table is identical either way; this only
adds local files for inspection.

**Duplicate primary keys with conflicting data.** If two downloaded rows share
a primary key, the loader checks whether they're actually identical: a benign
duplicate (same data, just re-sent) is collapsed automatically. But if they
**differ in their data**, that's a real problem — the primary key may be wrong,
or the feed is inconsistent — and the loader will not pick an arbitrary winner.
By default it writes the conflicting rows to
`<workdir>/rejects/<entity>_pkconflict.csv` and **stops the run** so you can
investigate (this is the SAS loader's behavior). The error names the key, the
schema it came from, and which columns differ between the conflicting rows. If
a business column differs (a quantity, a price), the key is probably too
narrow: override it in a custom schema bundle as described above and report
it to SAS Technical Support. To instead survey the full
extent across every table in one pass, set `UDM_IGNORE_DUPLICATE_ERR=1` (or
`--ignore-duplicate-err`): the conflicting keys are dropped (their rows still
written to the rejects file), the rest of each table loads, and every table is
processed — so you find all the problem tables at once instead of one per run.

---

## Column widths

Table columns use the **exact** widths from the UDM schema by default — a
`char(1)` flag is `char(1)`, a `varchar(36)` id is `varchar(36)` (matching the
SAS loader; no inflated widths).

A load never widens a column. If a value is longer than its column allows
(for example a `char(1)` flag holding `"10"`, or a non-Latin carrier name in a
`varchar(36)` on Redshift), the table's load fails before any data is written,
naming the column, its declared width, the longest value and where it is. Use
`--reject-overlength` to load the other rows and set those aside in
`<workdir>/rejects/<entity>_overlength.csv`, or correct the column width in a
custom schema bundle and apply it with `--ddl`.

Widths are counted the way the target counts them. Postgres `VARCHAR(n)`
holds n **characters**; Redshift `VARCHAR(n)` holds n **bytes**, and non-Latin
text takes 2–4 bytes per character in UTF-8. So `โทรฉุกเฉินเท่านั้น` (18
characters, 54 bytes) fits `varchar(36)` on Postgres but not on Redshift.

> `UDM_VARCHAR_HEADROOM=N` (in `.env`) multiplies every text width by N when
> `--ddl` creates tables, for byte headroom on Redshift. It changes the
> table definition, so set it before `--ddl` and keep it the same for every
> later run; a load with a different value fails its pre-flight check.

## Timestamps and timezones

CI360 delivers all UDM timestamps in **UTC**. The loader keeps `*_dttm`
columns as-is (UTC) and converts each `*_dttm_tz` column to the timezone in
**`UDM_TIMEZONE`** (default `America/New_York`, matching the SAS loader),
storing it as a naive local timestamp — so every event carries both a UTC and
a local-time form. Set `UDM_TIMEZONE` in `.env` to your tenant's IANA timezone
(e.g. `Europe/Amsterdam`, `Asia/Tokyo`). The effective timezone is printed at
the start of every load.

> On **Windows** there is no built-in IANA timezone database, so the `tzdata`
> package (in `requirements.txt`) supplies it. If you see an error about an
> unknown timezone, run `pip install -r requirements.txt` again.

---

## Logging

Every run writes a log file to **`<workdir>/logs/udm_pipeline_<timestamp>.log`**
(the path is printed at the start of each run). Runs started in the same
second get separate files with a numeric suffix. The first line records
the application version (for example, `udm_pipeline 0.2.0`), which is also
printed to the console. Like the SAS loader's per-execution log, it also captures:

- the full `CREATE TABLE` DDL for every table (no `--show-ddl` needed),
- every SQL statement sent to the database (TRUNCATE, ALTER, the
  merge-staging steps, batched INSERTs with row counts),
- all warnings and the exact error when a run fails.

When reporting a problem, attach the log file for the failing run.
Log files accumulate one per run — they are plain text and small, but feel
free to delete old ones; nothing reads them back.

> Credentials never appear in the log: connection passwords aren't logged,
> and the Redshift `COPY ... CREDENTIALS` clause is redacted.

---

## Scheduling

Run a daily incremental that pulls anything new since the last run and
upserts it into the warehouse.

**macOS / Linux (cron):**
```bash
0 2 * * * cd /path/to/ci360-udm-python-loader && \
    .venv/bin/python3 udm_pipeline.py detail --download --load \
        >> /var/log/udm-loader/detail.log 2>&1
```

**Windows (Task Scheduler):** create a daily task that runs the venv's
Python against the script from the repository directory. From an elevated
prompt, for example:
```bat
schtasks /create /tn "UDM detail load" /sc daily /st 02:00 ^
    /tr "C:\path\to\ci360-udm-python-loader\.venv\Scripts\python.exe C:\path\to\ci360-udm-python-loader\udm_pipeline.py detail --download --load"
```
(Set the task's "Start in" directory to the repository folder so it finds
`.env`, or pass `--workdir` with an absolute path.)

Run separate jobs for `detail` and `snapshot`. The snapshot mart is a
full pull every time, so most customers schedule it daily or weekly,
not hourly.

---

## Troubleshooting

**`RuntimeError: Required env var CI360_TENANT_ID is not set`** — `.env`
isn't being found. Confirm you copied `.env.example` to `.env` in the
repository root (next to `udm_pipeline.py`), and that you're invoking the
command from that directory (or that the file exists in your current
working directory).

**`RuntimeError: State DB ... belongs to tenant X, but CI360_TENANT_ID is Y`**
— A workdir is pinned to the tenant it was first downloaded against, so two
tenants can't silently share one `<workdir>/state.db` and mix their download
histories. Use a separate `--workdir` (or `UDM_WORKDIR`) for each tenant, or
wipe the existing workdir if you intend to switch it to a different tenant.

**`psycopg2.OperationalError: FATAL: permission denied for schema X`** —
The Redshift user lacks `CREATE TABLE` permission in that schema. Either
grant permission, or fall back to writing into a schema the user owns
(typically `public` with `REDSHIFT_TABLE_PREFIX=udm_`).

**`value(s) longer than the column allows`** — A value is longer than its
column's declared width, measured in characters on Postgres and bytes on
Redshift. Nothing was loaded for that table and its files were kept. See
[Column widths](#column-widths) for the options. (This check replaces the
`StringDataRightTruncation` errors Redshift used to raise mid-load.)

**`does not exist. A load never creates tables`** or **`does not match the
schema`** — Run the `--ddl` command the message names, or
`--ddl --check` for a report on every table. See
[Load pre-flight checks](#load-pre-flight-checks).

**`data rows have up to M fields but the schema defines N columns, and extra
field(s) ... contain data`** — A data row had **more** fields than the schema
defines, and the extra fields hold values. Narrower or ragged rows are
null-filled automatically, and extra fields that are empty in every row are
ignored, so this only fires when real data would be dropped: usually a schema
newer than the sidecar, an embedded `\x01` delimiter inside a text value, or a
wrong/corrupt file. The message names the file, line and extra values; inspect
that row, and if the file looks corrupt, re-pull that window with
`--reload --start <ts> --end <ts>`. If CI360 has simply added trailing fields
the schema doesn't describe yet, `--ignore-extra-fields` loads the schema's
columns and drops the extras with a warning.

> **Assumption — append-only schemas.** The automatic handling of
> variable-width detail files (where some hours have more columns than
> others) relies on UDM schema changes being **append-only**: when a table
> gains columns over time, the new columns are added at the *end*. The wire
> format is headerless, so fields are bound to columns **by position**, and
> a narrower row's missing fields are assumed to be the *trailing* ones and
> are null-filled. If a future schema change ever **inserts or reorders** a
> column in the middle of an existing table, this positional binding would
> silently misalign every column after that point *without* raising an
> error. So: if you ever see wrong values in columns after a UDM schema
> change, check this assumption first — the fix would be to bind columns by
> name/`column_sequence` from the schema sidecar per file, rather than by
> position. The same assumption underlies `--ignore-extra-fields`, which
> treats extra fields as new columns appended at the end.

**Download stops mid-run / network timeouts** — The downloader retries
3× on 429/5xx with exponential backoff, and TCP keepalives are on by
default. For very-slow links, raise `CI360_TIMEOUT_READ` in `.env`.

**Re-loading after corruption / back-filling** — Use `--reload` with an
explicit `--start`/`--end` to re-pull a window regardless of saved state
(see [Re-downloading a past window](#re-downloading-a-past-window)); the
loader's primary-key merge replaces those rows cleanly. The incremental
position lives in `<workdir>/state.db` if you ever need to inspect it
directly.

---

## How it relates to the SAS tools

This Python port preserves the externally-visible behavior of the SAS
download client and loader it replaces (independent of UDM schema
version):

- Same Discover Service endpoints, same query-parameter conventions.
- Same SQLite-backed download history (the SAS client's two parallel
  `*_download_history` and `*_reset_history` datasets are collapsed into
  one `download_history` table with a `reset` column).
- Same load model as the SAS loader: detail/event tables merge by primary
  key (delete-matching-key then insert) and snapshot/metadata tables reload
  in full — no synthetic `datekey` column is added to the warehouse tables.
- Same per-target env-var prefix (`REDSHIFT_*`, `POSTGRES_*`).
- Same reset protocol: `was_downloaded?` → `already_applied?` → apply.
- Same delete-after-load watermark — files are removed once their table
  loads cleanly (overridable with `--keep-files`).

Deliberate divergences are limited and documented inline in the source.
The most visible ones:

- Filenames: the SAS client writes `<entityName>.gz`, while this tool uses
  `<entity>_<datekey>_part<N>.csv.gz` so multiple hours and parts coexist on
  disk before loading.
- Primary keys: the SAS loader reads them from its `METADATA_TABLE.csv`; this
  tool uses the `primary_key` flags in CI360's schema JSON (schema 20+), which
  differ for some tables.
- Table definitions: a load never creates or alters tables (`--ddl` does), and
  never widens columns.
