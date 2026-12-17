# UDM DB Loader Release Notes

## Version 2026.12

### Usage
- Schema V23 DDL and ETL files are included for the supported database engines. 
- Schema V23 adds fields for usage, journeys, email sends, and business contexts. See the [SAS Schema 23 announcement](https://communities.sas.com/t5/SAS-Customer-Intelligence/Updates-for-Schema-23-in-the-UDM-for-SAS-Customer-Intelligence/m-p/995141) for the complete list,
- ORDER_DETAILS includes row_no in its documented composite key with event_id. The generated ETL excludes source rows with a missing event_id or row_no; review the impact on historical data before loading.

### Implementation
- Review and validate the migration DDL for your database before running it.
- V22-to-V23 migration scripts add ORDER_DETAILS.row_no as nullable but do not update the existing primary key. Review the historical data and apply any required database-specific key changes manually.


## Version 2026.08

### Usage
- This release is tested with UDM schema V22. 
- New flags include or exclude the CDM tables and the dbtReport table from the DDL and load process.
- In February 2026, with schema version 20, a new detail_id column was added to some of the dbtReport tables as primary key. Rows from before February 2026 don't have data for that column. As data with blank values in primary key columns cannot be uploaded to the database, those rows are discarded by this utility. To analyse historical data from the dbtReport tables use the Discover detailed tables instead.

## Implementation
- Previous versions of this tool adapted the timezone of the \*_dttm_tz  columns from UTC to the local timezone. The tenant configuration should now be used to do that. Take this into account during upgrades.
- New SEGMENT_MEMBERSHIP.user_identifier_val column has a length of 5000. This will be adapted to varchar(256). IDENTITY_ATTRIBUTES.user_identifier_val is similar. Expected values for both columns are up to 170 characters long, so varchar(256) is sufficient.


## Development
- The five create\_\<database\>\_etl.sas macros have been removed. The ETL logic has been unified and split up in create_etl.sas, create_etl_full.sas and create_etl_incremental.sas.
- The METADATA_TABLE.csv has been replaced by MISSING_PRIMARY_KEYS.csv.
- The MISSING_PRIMARY_KEYS.csv can be used to flag additional columns as primary keys in the unlikely event that the schema JSON primary key flagging is incomplete. Flagging for schema V22 has been done.
