# CI360 UDM Excel Downloader

**Version 1.0.0 - Initial release**

A lightweight tool for downloading CI360 UDM data to Excel for investigation, testing, and troubleshooting.
It is not a production ETL.

See [release notes](RELEASE_NOTES.md).

## Example output
Summary sheet:

<img src="images/summary-sheet.png" alt="Summary sheet" width="600">

A table sheet:

<img src="images/table-sheet.png" alt="Table sheet" width="600">

## Windows
1. Copy the `ci360-udm-excel-downloader` folder from the repository to a location on your computer where you want to run the tool. The workbooks will be saved there too.
2. Install Python 3.9 or later and make sure it is on PATH.
3. Double-click `setup.bat`. It installs what the tool needs and creates a `.env` file.
4. Open `.env` in an editor, for example Notepad. Enter your gateway host, tenant ID and client secret; review the settings below. Keep the file name `.env` (not `.env.txt`).
5. Double-click `download.bat` to download the data.

## Linux / WSL
```
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
cp .env.example .env    # then edit .env
./download.sh
```
On Debian/Ubuntu, `python3 -m venv` may require `sudo apt install python3-venv`.

## Before you run
Keep `.env` private: it contains your credentials. Never commit or share it.

Edit `.env` and set:
- **Time window:** `START_TIMESTAMP` / `END_TIMESTAMP` (UTC, max 62 days, 10-minute boundaries). Applies to partitioned (transaction) data only.
- **Categories:** `CATEGORY`, comma separated or `ALL`. Only take what you need, `ALL` is large.
- **Schema version:** `SCHEMA_VERSION` for your tenant.

Partitioned tables are only included if they have data in the window. Non-partitioned (metadata) tables are always included, also the empty ones. Tables are cut at 1,048,575 rows (Excel limit).

## Output
Files are written to the folder you run from, one workbook per data type, with a Summary sheet and one sheet per table:
- `udm-YYYYMMDD-HHMM-partitioned.xlsx`
- `udm-YYYYMMDD-HHMM-non-partitioned.xlsx`

The timestamp in the file name is when the extract was run (UTC). The time window of the partitioned data is on the Summary sheet.

## Links (SAS Help Center)
- [Prerequisites to Use the Marketing Gateway API](https://documentation.sas.com/doc/en/cintcdc/production.a/cintapis/rest-mkt-gateway-prereq.htm): where to get gateway host, tenant ID and secret
- [Download Detail Tables](https://documentation.sas.com/doc/en/cintcdc/production.a/cintag/dat-export-api-detail.htm): API parameters
- [List of Data Tables by Category](https://documentation.sas.com/doc/en/cintcdc/production.a/cintdd/db-tables-by-category.htm)
