# Unreleased

## Fixed

- Explicitly open downloaded gzip chunks in binary read mode to prevent a warning and read failures.

# Release 1.0.0 - Initial release

## Added

- Download partitioned CI360 UDM transaction data for a configurable UTC time window.
- Download non-partitioned CI360 UDM metadata.
- Export downloaded data to Excel workbooks with a Summary sheet and one sheet per table.
- Support category selection, schema selection, and configurable maximum rows per table.
- Provide Windows setup and download scripts plus Linux/WSL setup instructions.
- Add HTTP retry handling for gateway and S3 requests.

## Notes

- This tool is intended for investigation, testing, and troubleshooting; it is not a production ETL.
- Keep `.env` private and never commit credentials.
