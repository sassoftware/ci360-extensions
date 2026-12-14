# CI360 Audience Loader

FastAPI application for creating SAS Customer Intelligence 360 file-upload
audiences and replacing their member data from uploaded files.

Version 1.0.0: see the [release notes](RELEASE-NOTES.md).

![Audience data preview and new audience configuration](images/screenshot.png)

## Run Locally

Requires Python 3.11 or newer and a CI360 tenant licensed for SAS 360 Audiences.

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
cp tenants/demo.env.example tenants/demo.env
chmod 600 tenants/demo.env
# Edit tenants/demo.env with your tenant's actual credentials.
.venv/bin/python -m uvicorn app.main:app --host 127.0.0.1 --port 8000 --workers 1
```

Open http://127.0.0.1:8000. Interactive API documentation is at `/docs`.

## Tenant Configuration

Create one `tenants/<profile-key>.env` file per tenant. Profile keys use lowercase
letters, digits, hyphens, and underscores. The filename is the application's
stable profile key; `CI360_TENANT_ID` is the CI360 access-point tenant identifier.

| Variable | Purpose |
| --- | --- |
| `CI360_TENANT_NAME` | Display name in the tenant selector |
| `CI360_GATEWAY_HOST` | External gateway hostname or HTTPS origin |
| `CI360_TENANT_ID` | Access-point tenant identifier |
| `CI360_CLIENT_SECRET` | Access-point client secret used to sign the static JWT |
| `CI360_API_USER` | Required API credential username |
| `CI360_API_SECRET` | Required API credential secret |

The backend exchanges the static JWT and API credentials for an access token.
Profiles are parsed independently and validated at startup; invalid or missing
profiles prevent startup. Restart after configuration changes.

With one configured tenant, the app selects it automatically and displays its
name without a dropdown. With multiple tenants, use the tenant selector.

Credentials are stored directly in local `.env` files for now. These are ignored
by Git. Commit only placeholder `.env.example` files. Credentials are never
sent to the browser or intentionally logged. Restrict file permissions to the
server account.

`TENANT_CONFIG_DIR` overrides the profile directory.

## Workflow

1. Select a tenant and upload CSV, XLSX, TXT, DAT, or TAB data (maximum 100 MB).
2. Review the sampled preview. Processing and validation always use the full file.
3. Create a new audience or select an existing file-upload audience.
4. For a new audience, choose the CI360 identity type and column containing existing IDs, adjust column
   types and optional Email/Phone roles, and apply the schema.
   **Revert changes** restores the last applied schema, or the initial file settings
   if nothing has been applied yet.
5. For an existing audience, click **Apply schema**. Required column names must
   match case-insensitively; missing columns make the audience unavailable.
   The schema sets column types and order, and excludes extra source columns.
   Review the updated preview, then click **Upload** on the selected audience.
6. Submit the data and monitor CI360 processing.

**Existing-audience imports replace all member data; they do not append.**
The UI requires confirmation, and the API requires `confirm_replace: true`.

Supported known identity types are `subject_id`, `customer_id`, and `login_id`.
New audiences default to `subject_id`. Existing audiences use their configured
identity type; other types are shown as unavailable.
The ID column can have any unique, non-blank text header. IDs must already exist,
must be non-blank and unique, and are preserved as strings. No hashing or
generation occurs. Email and Phone columns are optional and distinct from the
ID column and each other.

Delimited files use UTF-8 (with Windows-1252 fallback) and comma, semicolon, tab,
or pipe delimiters. Headers retain spelling and case, with surrounding whitespace
removed; duplicate headers are rejected case-insensitively. XLSX uses the first
sheet, with a 250 MB expanded-content limit. Store Excel IDs as **text**:
display formatting on numeric cells cannot reliably preserve leading zeros or
digits already lost by Excel.

## Sessions and Deployment

This is an internal application with **no built-in login**. Put it behind your
organization's access controls before exposing it beyond localhost. Every user
who can reach it can use every configured tenant. Session separation is not
tenant authorization.

Uploads live in private temporary directories, isolated by an opaque session
token kept in per-tab browser `sessionStorage` and sent in the `X-Session-Token`
header. Each browser tab therefore works in its own independent session; a
reload keeps the tab's session. Sessions expire after two hours of inactivity;
expired files are cleaned up periodically. Files are discarded when replaced,
when switching tenants, or at clean shutdown. There is no restart recovery.
Abrupt process termination can leave OS temporary files; use ephemeral `/tmp`
storage or normal OS temporary-directory cleanup in production.

Use **one application worker / one replica**: session and tenant metadata are
in process memory. Multi-worker deployment requires a shared session store and
is not implemented. Imports are synchronous HTTP submissions followed by browser
polling every five seconds for up to one hour. Closing the page does not cancel
CI360 processing. Failed or ambiguous submissions are not automatically retried;
check CI360 before starting another operation.

## Docker

Configure tenant profiles as described above, then start with Docker Compose:

```bash
docker compose up --build -d
```

Open http://127.0.0.1:8000. To stop and remove the container:

```bash
docker compose down
```

Compose runs one application instance, mounts `./tenants` read-only, and uses
temporary in-memory upload storage. Restarting the container discards sessions
and uploads.

Alternatively, run Docker directly:

```bash
docker build -t ci360-audience-loader .
docker run --rm -p 127.0.0.1:8000:8000 \
  --mount type=bind,src="$(pwd)/tenants",dst=/run/tenants,readonly \
  --tmpfs /tmp:rw,noexec,nosuid,size=1g \
  ci360-audience-loader
```

The container runs as UID 10001. Ensure this account can read the mounted tenant
files and traverse their directory (for example via ownership or a filesystem
ACL) without making secrets world-readable. Credential files are excluded from
the Docker build context and are never copied into the image.

## Development

```bash
.venv/bin/python -m pip install -r requirements-dev.txt
.venv/bin/python -m pytest
.venv/bin/python -m ruff check app tests
.venv/bin/python -m pyright
```
