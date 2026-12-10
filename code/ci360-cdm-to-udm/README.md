# CI 360 CDM to UDM

Because the CI 360 Common Data Model (CDM) is being deprecated, use the CI 360 Unified Data Model (UDM) instead. The CDM data originates from the UDM, so all of it remains available there.

This asset is for sites that have downloaded CDM data for years, are now switching to UDM data, and want to keep their historical contact and response data.

Older data in the CDM_Contact_History (CH) and CDM_Response_History (RH) tables is no longer available for download. This asset offers two ways to avoid losing it:

1. Transfer the data to the UDM CH and RH tables.
2. Rename the CDM CH and RH tables and columns to match the UDM structure.

The other CDM tables hold no historical data and are fully refreshed on each load, so they need no transfer or changes. Some CDM tables are always empty; leave them as they are or, preferably, drop them.

## Transfer the data

This approach is lower risk because existing tables are not altered. The trade-off is longer processing time and twice the storage space for the CH and RH tables while the transfer runs.

Steps:

1. Update the connection details in CDM_to_UDM_data_transfer.sas.
2. Run the program.
3. Deploy the UDM load process in SAS code ([ci360-download-client-sas](https://github.com/sassoftware/ci360-download-client-sas) and [ci360-udm-db-loader](https://github.com/sassoftware/ci360-extensions/tree/main/code/ci360-udm-db-loader)) or Python code ([ci360-udm-python-loader](https://github.com/sassoftware/ci360-extensions/tree/main/code/ci360-udm-python-loader)).
4. Decommission the CDM load jobs.
5. Delete the CDM tables, then deploy [cdm-as-views](https://github.com/sassoftware/ci360-extensions/tree/main/code/ci360-cdm-as-views) for backward compatibility.

## Change CH and RH table names and layouts

This approach suits very large CH and RH tables. However, it breaks the CDM load process, so you must stop the CDM jobs and have the UDM jobs in place beforehand. You may also need to deploy [cdm-as-views](https://github.com/sassoftware/ci360-extensions/tree/main/code/ci360-cdm-as-views) immediately for backward compatibility.

Steps:

1. Deploy the UDM load process in SAS code ([ci360-download-client-sas](https://github.com/sassoftware/ci360-download-client-sas) and [ci360-udm-db-loader](https://github.com/sassoftware/ci360-extensions/tree/main/code/ci360-udm-db-loader)) or Python code ([ci360-udm-python-loader](https://github.com/sassoftware/ci360-extensions/tree/main/code/ci360-udm-python-loader)) before you make this change.
2. Decommission the CDM load jobs.
3. Update the connection details in CDM_to_UDM_rename.sas.
4. Run the program.
5. Delete the CDM tables, then deploy [cdm-as-views](https://github.com/sassoftware/ci360-extensions/tree/main/code/ci360-cdm-as-views) for backward compatibility.

## Discouraged approach

A third option is to stop loading new data into the CDM CH and RH tables, load it into the UDM CH and RH tables instead, and keep both sets of tables. Users would then have to query both sets to get the full picture. We recommend one of the two previous approaches instead, which resolve this complexity at the source.

## CDM Data with non-CI 360 origin

The CDM_CONTACT_HISTORY table contains a few columns, such as external_contact_info_1_id and external_contact_info_2_id, that are not available in the CONTACT_HISTORY table. Although CI 360 does not populate these columns, your environment may run a custom job that does.

If so, we recommend adapting that job to store these columns in a separate table, maintaining a one-to-one relationship with the CONTACT_HISTORY table.
