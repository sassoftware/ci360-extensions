# Upload New Identities to CI360

## Overview

This process automates a recurring load of identities from an on-premises database to CI360. It tracks what has already been sent and only new identities are uploaded each time this is run.

This process is implemented via standard .sas files executed on the command line (or scheduled to be run by the sas command)

## Installation
### Getting Started
When implementing this process, you will need to review and/or adjust the following:
* Create a General Agent in the CI 360 UI and get the tenant ID and secret for your JWT authentication.
* In CI360, Administration>Table Management, create a new table with table type "Customer" (If you already have a table with table type "Identity", this tool will work with that type also.  However, use of this table type for new tables is deprecated). The name of this table is assumed to be "IdMap" as a default in the configuration.  It can be modified as needed. Include one of more ids that you intend to upload. For example, if you intend to upload subject_id and login_id, then include those two data items and specify the appropriate identity type for each. Sample descriptor with one data item is provided for reference "IdentityMap.json" in the root directory: code\ci360-new-identities-uploader\
* Edit the initialize_parameters.sas file and update tenant, database, and other relevant variables.  See the table below named "Customer Specific Variables" for details.
* Use the sample SQL in create_idmap_tables.sas to create the tables CI360_IDMAP_PENDING and CI360_IDMAP_PROCESSED.  The SQL is tested with SQLServer.  If you are using a different database, you may need to adapt to the database syntax.  You may also choose to create the tables in database using your favorite SQL client (The column names and other specifications must match). This sample SQL is for one time/setup purpose only.  Note that all the columns specified in "db_upload_list" variable, must be present in each table with identical names. The sample SQL refers to a new schema "idmapdb".  The use of a new schema is recommended but not mandatory and a pre-existing schema may be used (possibly, with a different name).  "subject_id" column is mandatory.  Further, these two tables must be allowed to SQL-join with the view/table that is described in the next item below.
* The keys listed in initialize_parameters.sas file (db_upload_list) must be retrieved from your customer data mart through a database view.  If all the keys specified in db_upload_list are not present on a single database table, then you may need to join the appropriate tables.  Create a database view similar to the following with the exact columns that you specified as (db_upload_list) parameter.  For eg.
    create view Datamart.v_idmap_view as
      select a.customer_id as subject_id
        ,b.login_user as login_id
        ,a.last_updated_ts
        from <my-customer-table> a
          left join <my-web-table> b
            on a.customer_id = b.customer_id
If the view is created with a different schema, that schema/table name may be specified in the MTable variable in "initialize_parameters.sas". The column "last_updated_ts" is used to incrementally scan the table for new rows inserted since the last load.  Ensure that the data type of this column matches the data type selected for CI360_IDMAP_PENDING and CI360_IDMAP_PROCESSED.
If your database schema does not allow you to easily capture a last updated timestamp, you may adapt the following SQL that excludes what was previously loaded by querying CI360_IDMAP_PROCESSED.
    create view Datamart.v_idmap_view as
      select a.customer_id as subject_id
        ,b.login_user as login_id
        ,sysdatetime() as a.last_updated_ts
        from <my-customer-table> a
          left join <my-web-table> b
            on a.customer_id = b.customer_id
        where not exists
            (select idp.subject_id 
              from idmapdb.CI360_IDMAP_PROCESSED idp 
              where idp.subject_id = a.customer_id and b.login_user is not null)
* The file macros/check_tables_ddl.sas does not need customization, if the two tables CI360_IDMAP_PENDING and CI360_IDMAP_PROCESSED have already been created in the database.  This macro merely checks for their presence.  If the tables are not found, this macro attempts to create the tables with default database attributes. 
* Customize macros/generateidmap.sas. The SELECT statement must query the columns corresponding to the "db_upload_list" from the customer data mart.  The order of these columns in the SELECT statement must match the "db_upload_list" column order.
* Customize macro/sendidmap.sas.  ) based on identity types being mapped. Note that order of attributes must align to the descriptor definition.


### File Overview
The following files are included in the main folder of this project:
* IdentityMap.json
  - Contains the JSON used to create a descriptor in CI 360.
  - This is a included for documentation purposes only.  Used the Administration>Table Management and the UI to create your table.

* initialize_parameters.sas
  - Contains sensitive information like user names, passwords, and the database LIBNAME statement.
  - MUST be customized for all customers.

* idmapping_exec.sas
  - Standard .sas file executed on the command line to run the process
  - calls loadidentities.sas

Code included in the macro folder:
* check_tables_ddl.sas
  - Contains the db agnostic DDL required to create the two tables used by this process (CI360_IDMAP_PENDING and CI360_IDMAP_PROCESSED). 
  - MUST be customized and run manually for customer's standards for schema name, tablespaces, etc.
  - MUST be customized to reflect the identity types used by this customer.
  - ONLY use identity type column names (SUBJECT_ID, LOGIN_ID, CUSTOMER_ID).

* generateidmap.sas
  - Contains the logic used to query the database and build the list of identities to be sent to 360.
  - Customization is needed and described above.

* sendidmap.sas
  - Contains the logic used to export from the IDMAP tables to a file and upload it to CI 360.
  - All 'Customer' type files uploaded are automatically processed for identities
  - This program should not require modification.

* idmappingprocess.sas
  - Performs the upload of the file of identities to CI360
  - Remainder of this program should not require modification.

* loadidentities.sas
  - Controller that orchestrates the extraction of new customer identifier from the on_prem primary subject table
  - Variables MUST be customized for each customer's environment
  - call idmappingprocess.sas

* run_idmap.bat
  - Sample windows command file to execute this process.  Update the configuration section to specify the location of sas executable and configuration file as well the location where you installed this tool and the location of the listing output.  You may use the task scheduler to execute this command file daily or on another schedule.

* run_idmap.sh
  - Sample linux shell script to execute this process.  Update the shell variables at the top of the file to match your install location, and the location of the sas executable.


### Customer-Specific Variables

These variables should always be updated based on your customer environment.

| Variable | Default Value | Description |
| -------- | ------------- | ----------- |
| api_agent | *Custom* | Access Point agent name defined in 360 UI. This is for documentation only |
| api_tenant | *Custom* | Tenant ID shown on Access Point in 360 UI |
| api_secret | *Custom* | Access Point secret generated in 360 UI |
| ci360_env | prod.ci360.sas.com | Change this as necessary based on which realm the tenant is in |
| descriptor_name | IdMap | Name of the descriptor created for identity mapping (New table created in 'Getting Started' above) |
| import_wait_mins | 120 | How long to wait for import to complete before timing out |
| db_upload_list  | subject_id, login_id | A comma separated list of identifiers. Adjust based on what you are uploading. The first column must be subject_id. Only use standard identity type names, for eg., (SUBJECT_ID, LOGIN_ID, CUSTOMER_ID).|
| id_column_len | 64 | If your columns in db_upload_list are wider, increase as needed |
| idmap_source_vw | cmdm.v_idmap_view | A fully qualified view/table name that retrieves the identities to be uploaded with the identities specified in db_upload_list above. The library name "cmdm" (in this example) must be assigned here or pre-assigned via SAS Management console |
| sas_db_libref_idmap | idmaplib | The LIBNAME where the tables processed/updated by this process CI360_IDMAP_PROCESSED/CI360_IDMAP_PENDING will be found.  This can be same as the libname for idmap_source_vw.  The libname must be assigned in INITIALIZE_PARAMETER.sas or pre-assigned via SAS Management console|



### Process Variables 

These variables normally do not need to be changed, but can be adjusted if necessary.

| Variable | Default Value | Description |
| -------- | ------------- | ----------- |
| sas_utility_library | CI360UTL | the location of the CI360Utilities DS2 package or where it will be created |
| sas_utility_path | &sas_include_path./util | where to create the CI360Utilities package - normally same as include path |
| sas_utility_version | 4 | The minimum version of the CI360Utilities DS2 package required |
| sas_process_idmap_code | idmappingProcess.sas | Main orchestration process file |
| sas_generate_idmap_code | generateidmap.sas | needs to contain the GenerateIDMap() macro and set rc (1 | success) |
| sas_send_idmap_code | sendidmap.sas | needs to contain the SendIDMap() macro and set rc (1 | success) |
| sas_data_dir | &sas_include_path/output_file | the directory for output files.  The html summary report, rejected/failed csv files as well as the file uploaded during the last execution are saved here |
| sas_upload_file | &sas_include_path/idmap_upload.csv | full path to the file to use for uploads |
| sas_upload_code | &sas_include_path/upload_idmap.sas | full path of the dynamic code file to write to execute the upload |
| sas_db_libref_cust | idmapsrc | libref to use throughout when referencing ID Map source |
| sas_db_libref_idmap | idmapdb | libref to use throughout when referencing ID Map tables |
| sas_log_level | 1 | Possible log levels: 0=Errors Only, 1=Info, 2=Debug, 3=Trace (sensitive info obfuscated), 4=Trace (sensitive info plain text) |
| load_count | 6000000 | The updates are processed in batches of 6 Million |


## Running
  - Execute idmapping_exec.sas from the command line
    - On windows you can use run_idmap.bat (as described above)
    - On Linux, use the command:  
        cd <ci360-new-identities-uploader home/root directory>;
        ./run_idmap.sh idmapping_exec.sas
  - Process is typically run after the primary subject table has been updated in the on_prem db

## Outputs

The execution logs are written to the logs directory.  Two files are generated after successful completion.
  - idmapping_exec_timestamp.log - This is the SAS log that contains progress messages
  - idmapping_exec_timestamp.lst - This is the console/list  output. This file may not always be generated; it is retained for future enhancements.

The files generated in output_file directory are:
  - ci360_rejected_timestamp.csv  Rejected records following the identity import are stored here
  - ci360_failed_timestamp.csv    Failed records following identity import are stored here. Note, that failed rows are not reprocessed.  When/If needed, the appropriate rows can be included as the output of the v_idmap_view, in addition, to the normal updates.
  - ci360_import_report_timestamp.csv This contains various statistics generated during the process and used in producing the html report
  - ci360_import_report_timestamp.html A html report for the statistics in the csv file

The file upload_idmap.sas is generated/saved in the root folder.  This contains the last http upload command for audit/diagnostic purposes.  It is overwritten during each execution, and has no value except for debug purposes.

## Troubleshooting

After this tool has completed processing, you can access CI360:Administration>Table Management>Select your table for Edit> Import History to review the number of records processed/failed or rejected. These counts are those computed by CI360, whereas the html report generated by this tool will also contain the same information as computed by this tool.

For any individual identity, you can query CI360:Administration>diagnostics using one of the IDs that you used during the execution of this process. This will confirm that the CI360 cloud datastore is successfully updated.

Review the files generated that are identified in the "Outputs" section above, for additional errors/warnings.


## Additional Resources

[SAS Help Centre](https://go.documentation.sas.com/doc/en/cintcdc/production.a/cintag/ch-data-identities.htm)

## Note
  - Once a given subject_id and the associated login_id (for this example) are processed, this tool cannot update that relationship at a later date.  However, if you have initially added a database null/missing value for login_id, you are allowed to update that relationship at a later time.
  - The utility program ci360-new-identities-uploader/util/CI360Utilities.sas provided as part of this tool has minor code updates that are needed for the Id Mapping process. Do not replace this code with the another updated version.

