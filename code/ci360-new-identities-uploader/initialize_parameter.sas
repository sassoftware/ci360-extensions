/*****************************************************************************
 Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
 SPDX-License-Identifier: Apache-2.0
-----------------------------------------------------------------------------*/
/* Modification History                                                       */
/* 11/13/2026:  Reduce customization need by inferring attribute name/length  */
/* ****************************************************************************/
/* ***************************************/
/*    ALWAYS CUSTOMIZE THESE VARIABLES   */
/* ***************************************/
options nosymbolgen nomprint nomlogic;
options errabend;
/* CI360-specific variables */
%let api_agent =  'Access point for JWT';                           /* Name of Access Point from 360 UI */
%let api_tenant = 'f1f2f3f4f5f6f7f8f9f0f1f';		                /* Tenant ID from 360 UI*/
%let api_secret = 'tenant-secret-here';	                            /* Tenant secret from 360 UI */
%let ci360_env = prod.ci360.sas.com;		                        /* SAS AWS hostname suffix from 360 UI */
* %let ci360_env = training.ci360.sas.com;		                    /* SAS AWS hostname suffix from 360 UI */
%let descriptor_name = IdMap;									    /* the name of the descriptor used for upload ID mapping data */
%let import_wait_mins = 120;										/* How long to wait for the import to be ready in minutes */
%let db_upload_list = subject_id,login_id;
%let id_column_len = 64;											/* Increase the length if needed */
LIBNAME idmaplib dbname  Datasrc=name  SCHEMA=idmapdb               /* This is needed, if your libname is not pre-assigned */
insertbuff=32000 readbuff=32000 sql_functions=all
	user=user password=password;						  

LIBNAME cmdm dbname  Datasrc=name  SCHEMA=Datamart                /* This is needed, if your libname is not pre-assigned */
insertbuff=32000 readbuff=32000 sql_functions=all                   /* Adapt the libname to your environment                */
	user=user password=password;                                    /* This libname corresponds to idmap_source_vw below    */

/*
The libname you specify for idmap_source_vw must have been assigned above or pre-assigned in SMC.
*/
%let idmap_source_vw=%nrstr(cmdm.v_idmap_view);					/* Specify libname and table/view that contains the keys to upload    */
%let sas_db_libref_idmap = idmaplib;                                 /* libname for ID Map tables.  This must be assigned beforehand above */
									

/* ***************************************/
/* CONSTANTS - SHOULD NOT NEED TO CHANGE */
/* ***************************************/
%let idmap_vw_libname=%scan(&idmap_source_vw., 1, %str(.));
%let make_html=YES;
%let datetimenow=%sysfunc(datetime(), 15.);
%let datenow=%sysfunc(datepart(&datetimenow.));
%let expdate = %sysfunc(putn(&datenow., yymmddn8.),8.);
%let exptime = %sysfunc(compress(%sysfunc(putn(&datetimenow.,tod8.)),":"));
%let currdttm = &expdate.&exptime.;
%let sas_include_path = &IB_idmapping_path.;
%let sas_utility_library = CI360UTL;								/* the location of the CI360Utilities DS2 package or where it will be created */
%let sas_utility_path = &sas_include_path/util;						/* where to create the CI360Utilities package - normally same as include path */
%let sas_utility_version = 4;										/* The minimum version of the CI360Utilities DS2 package required */
%let sas_process_idmap_code = idmappingprocess.sas;					/* Main orchestration process file */
%let sas_generate_idmap_code = generateidmap.sas;					/* needs to contain the GenerateIDMap() macro and set rc (1 = success) */
%let sas_send_idmap_code = sendidmap.sas;							/* needs to contain the SendIDMap() macro and set rc (1 = success) */
%let sas_data_dir = %str(&sas_include_path/output_file);            /* The failed/rejected files are written here */
%let sas_upload_file = &sas_data_dir./idmap_upload.csv; 		    /* full path to the file to use for uploads   */
%let sas_upload_code = &sas_include_path/upload_idmap.sas;			/* full path of the dynamic code file to write to execute the upload */

%let sas_log_level = 1;

/* Possible log levels:
			    0 = Errors Only
				1 = Info
			    2 = Debug 
			    3 = Trace (sensitive info obfuscated)
			    4 = Trace (sensitive info plain text) */
options dbidirectexec  nosymbolgen nomlogic spool nomprint;
* options sastrace=',,,d' sastraceloc=saslog;
options 
	append      =  (sasautos="&sas_include_path./macro")
	append      =  (sasautos="&sas_include_path./util")
;
%LET load_count = 6000000;
%LET group_count = 1;

/*
Based on the value of db_upload_list above, we generate length/format/informat
statements that can be used during processing.  This avoids hard coding of these
values.
An attribute length of 64 is set here.  This can be changed as needed.
*/
%global attribute_len_list;
%global attribute_fmt_list;
%global attribute_infmt_list;
%global attribute_input_list;

%macro setup_upload_attrib;
	%local i value;
	%let attribute_len_list=;
	%let attribute_fmt_list=;
	%let attribute_infmt_list=;
	%let attribute_input_list=;

	%let i = 1;
	%let value = %qscan(%superq(db_upload_list), &i, %str(,));

	%do %while(%superq(value) ne );
		%let attribute_len_list=&attribute_len_list. length %superq(value)  $ 64 %str(;);
		%let attribute_fmt_list=&attribute_fmt_list. format %superq(value)  $64. %str(;);
		%let attribute_infmt_list=&attribute_infmt_list. informat %superq(value)  $64. %str(;);
		%let attribute_input_list=&attribute_input_list. %superq(value)  $;
		%let i = %eval(&i + 1);
		%let value = %qscan(%superq(db_upload_list), &i, %str(,));
	%end;

%mend setup_upload_attrib;

%setup_upload_attrib;
%check_tables_ddl;