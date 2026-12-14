# Release notes

## 1.0.0 - Initial release

- Create CI360 file-upload audiences and replace member data in existing audiences.
- Upload CSV, XLSX, TXT, DAT, and TAB files, preview data, and configure column
  types, identity, and optional email and phone roles.
- Validate the complete file before submission and monitor CI360 import status.
- Configure multiple tenants with required API credentials and separate
  per-browser-tab sessions.
- Run locally with Python or Docker Compose.

### Operational notes

- Existing-audience imports replace all member data, not append to it.
- The application has no built-in login. Protect it with external access
  controls before exposing it beyond localhost.
- Use one worker and one replica. Sessions and uploads are not recovered after
  a restart.
- Larger representative files and shared-deployment controls still require
  validation; see the [rollout checklist](docs/ROLLOUT.md).
