/*******************************************************************************/
/* Copyright(c) 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved. */
/* SPDX-License-Identifier: Apache-2.0                                         */
/* *****************************************************************************/
/* CDM to UDM table renames for CONTACT_HISTORY and RESPONSE_HISTORY           */
/*******************************************************************************/

%let database=POSTGRES;
%let dbserver=xxxxxxxxxxxxxxxxx;  
%let dbport=5432;      * needed for postgres e.g. 5432;
%let dbname=xxxxxxxxxxxxxxx;  * Database instance - case sensitive;  
%let dbschema=xxxxxxxxxxxxx;* Schema is case sensitive;
%let dbuser=xxxxxxxxxxxxx;   * user; 
%let dbpass=xxxxxxxxxxxxxxxxxxx; * lets you connect to database with a user ID; 
%let sql_passthru_connection =%str(SERVER=&dbserver. PORT=&dbport. USER=&dbuser. PASSWORD=&dbpass. DATABASE=&dbname.); * connection string for POSTGRES;

/* taget DB libname*/
libname target &database. &sql_passthru_connection. schema=&dbschema.; 

PROC SQL ;
	CONNECT TO &database. (&sql_passthru_connection.);
	/* Rename the table */
	EXECUTE (ALTER TABLE &dbschema..CDM_CONTACT_HISTORY RENAME TO CONTACT_HISTORY) BY &database.;
	/* Rename columns */
	EXECUTE (ALTER TABLE &dbschema..CONTACT_HISTORY RENAME COLUMN updated_dttm TO load_dttm) BY &database.;
	EXECUTE (ALTER TABLE &dbschema..CONTACT_HISTORY RENAME COLUMN rtc_id TO response_tracking_cd) BY &database.;
	EXECUTE (ALTER TABLE &dbschema..CONTACT_HISTORY RENAME COLUMN audience_occur_id TO aud_occurrence_id) BY &database.;
	/* Add columns */
	EXECUTE (ALTER TABLE &dbschema..CONTACT_HISTORY ADD COLUMN properties_map_doc varchar(4000) NULL) BY &database.;
	EXECUTE (ALTER TABLE &dbschema..CONTACT_HISTORY ADD COLUMN task_version_id varchar(36) NULL) BY &database.;
	EXECUTE (ALTER TABLE &dbschema..CONTACT_HISTORY ADD COLUMN event_designed_id varchar(36) NULL) BY &database.;	
	EXECUTE (ALTER TABLE &dbschema..CONTACT_HISTORY ADD COLUMN contact_channel_nm varchar(19) NULL) BY &database.;
	EXECUTE (ALTER TABLE &dbschema..CONTACT_HISTORY ADD COLUMN creative_id varchar(36) NULL) BY &database.;
	EXECUTE (ALTER TABLE &dbschema..CONTACT_HISTORY ADD COLUMN occurrence_id varchar(36) NULL) BY &database.;
	EXECUTE (ALTER TABLE &dbschema..CONTACT_HISTORY ADD COLUMN session_id_hex varchar(29) NULL) BY &database.;
	EXECUTE (ALTER TABLE &dbschema..CONTACT_HISTORY ADD COLUMN detail_id_hex varchar(32) NULL) BY &database.;
	EXECUTE (ALTER TABLE &dbschema..CONTACT_HISTORY ADD COLUMN message_id varchar(36) NULL) BY &database.;
	EXECUTE (ALTER TABLE &dbschema..CONTACT_HISTORY ADD COLUMN parent_event_designed_id varchar(36) NULL) BY &database.;
	EXECUTE (ALTER TABLE &dbschema..CONTACT_HISTORY ADD COLUMN task_id varchar(36) NULL) BY &database.;
	EXECUTE (ALTER TABLE &dbschema..CONTACT_HISTORY ADD COLUMN visit_id_hex varchar(32) NULL) BY &database.;
	/* Drop obsolete columns */
	EXECUTE (ALTER TABLE &dbschema..CONTACT_HISTORY DROP COLUMN optimization_backfill_flg) BY &database.;
	EXECUTE (ALTER TABLE &dbschema..CONTACT_HISTORY DROP COLUMN contact_dt) BY &database.;
	EXECUTE (ALTER TABLE &dbschema..CONTACT_HISTORY DROP COLUMN updated_by_nm) BY &database.;
	EXECUTE (ALTER TABLE &dbschema..CONTACT_HISTORY DROP COLUMN external_contact_info_1_id) BY &database.;
	EXECUTE (ALTER TABLE &dbschema..CONTACT_HISTORY DROP COLUMN contact_status_cd) BY &database.;
	EXECUTE (ALTER TABLE &dbschema..CONTACT_HISTORY DROP COLUMN external_contact_info_2_id) BY &database.;
	EXECUTE (ALTER TABLE &dbschema..CONTACT_HISTORY DROP COLUMN source_system_cd) BY &database.;
	/* Rename primary-key constraint */
    EXECUTE (ALTER TABLE &dbschema..CONTACT_HISTORY 
		RENAME CONSTRAINT CDM_CONTACT_HISTORY_pk TO CONTACT_HISTORY_pk) BY &database.;;
	/* Make load_dttm mandatory in case you want to use it for partitioning */
/*	EXECUTE (ALTER TABLE &dbschema..CONTACT_HISTORY ALTER COLUMN load_dttm SET NOT NULL) BY &database.;*/
   DISCONNECT FROM &database.;
QUIT;

PROC SQL ;
	CONNECT TO &database. (&sql_passthru_connection.);
	/* Rename the table */
	EXECUTE (ALTER TABLE &dbschema..CDM_RESPONSE_HISTORY RENAME TO RESPONSE_HISTORY) BY &database.;
	/* Rename columns */
    EXECUTE (ALTER TABLE &dbschema..RESPONSE_HISTORY RENAME COLUMN rtc_id TO response_tracking_cd) BY &database.;
    EXECUTE (ALTER TABLE &dbschema..RESPONSE_HISTORY RENAME COLUMN updated_dttm TO load_dttm) BY &database.;
    EXECUTE (ALTER TABLE &dbschema..RESPONSE_HISTORY RENAME COLUMN response_type_cd TO response_nm) BY &database.;
    EXECUTE (ALTER TABLE &dbschema..RESPONSE_HISTORY RENAME COLUMN response_channel_cd TO response_channel_nm) BY &database.;
    EXECUTE (ALTER TABLE &dbschema..RESPONSE_HISTORY RENAME COLUMN audience_occur_id TO aud_occurrence_id) BY &database.;
    EXECUTE (ALTER TABLE &dbschema..RESPONSE_HISTORY RENAME COLUMN content_id TO message_id) BY &database.;
	/* Add columns */
	EXECUTE (ALTER TABLE &dbschema..RESPONSE_HISTORY ADD COLUMN visit_id_hex varchar(32)) BY &database.;
	EXECUTE (ALTER TABLE &dbschema..RESPONSE_HISTORY ADD COLUMN occurrence_id varchar(36)) BY &database.;
	EXECUTE (ALTER TABLE &dbschema..RESPONSE_HISTORY ADD COLUMN journey_occurrence_id varchar(36)) BY &database.;
	EXECUTE (ALTER TABLE &dbschema..RESPONSE_HISTORY ADD COLUMN journey_id varchar(36)) BY &database.;
	EXECUTE (ALTER TABLE &dbschema..RESPONSE_HISTORY ADD COLUMN event_designed_id varchar(36)) BY &database.;
	EXECUTE (ALTER TABLE &dbschema..RESPONSE_HISTORY ADD COLUMN creative_id varchar(36)) BY &database.;
	EXECUTE (ALTER TABLE &dbschema..RESPONSE_HISTORY ADD COLUMN session_id_hex varchar(29)) BY &database.;
	EXECUTE (ALTER TABLE &dbschema..RESPONSE_HISTORY ADD COLUMN task_id varchar(36)) BY &database.;
	EXECUTE (ALTER TABLE &dbschema..RESPONSE_HISTORY ADD COLUMN detail_id_hex varchar(32)) BY &database.;
	EXECUTE (ALTER TABLE &dbschema..RESPONSE_HISTORY ADD COLUMN parent_event_designed_id varchar(36)) BY &database.;
	EXECUTE (ALTER TABLE &dbschema..RESPONSE_HISTORY ADD COLUMN task_version_id varchar(36)) BY &database.;
	/* Drop obsolete columns */
	EXECUTE (ALTER TABLE &dbschema..RESPONSE_HISTORY DROP COLUMN conversion_flg) BY &database.;
	EXECUTE (ALTER TABLE &dbschema..RESPONSE_HISTORY DROP COLUMN inferred_response_flg) BY &database.;
	EXECUTE (ALTER TABLE &dbschema..RESPONSE_HISTORY DROP COLUMN response_dt) BY &database.;
	EXECUTE (ALTER TABLE &dbschema..RESPONSE_HISTORY DROP COLUMN response_val_amt) BY &database.;
	EXECUTE (ALTER TABLE &dbschema..RESPONSE_HISTORY DROP COLUMN updated_by_nm) BY &database.;
	EXECUTE (ALTER TABLE &dbschema..RESPONSE_HISTORY DROP COLUMN source_system_cd) BY &database.;
	EXECUTE (ALTER TABLE &dbschema..RESPONSE_HISTORY DROP COLUMN response_cd) BY &database.;
	EXECUTE (ALTER TABLE &dbschema..RESPONSE_HISTORY DROP COLUMN external_contact_info_2_id) BY &database.;
	EXECUTE (ALTER TABLE &dbschema..RESPONSE_HISTORY DROP COLUMN external_contact_info_1_id) BY &database.;
	EXECUTE (ALTER TABLE &dbschema..RESPONSE_HISTORY DROP COLUMN content_version_id) BY &database.;
	EXECUTE (ALTER TABLE &dbschema..RESPONSE_HISTORY DROP COLUMN content_hash_val) BY &database.;
	EXECUTE (ALTER TABLE &dbschema..RESPONSE_HISTORY DROP COLUMN contact_id) BY &database.;
	/* Rename primary-key constraint */
	EXECUTE (ALTER TABLE &dbschema..RESPONSE_HISTORY
		RENAME CONSTRAINT CDM_RESPONSE_HISTORY_pk TO RESPONSE_HISTORY_pk) BY &database.;
	/* Make load_dttm mandatory in case you want to use it for partitioning */
/*	EXECUTE (ALTER TABLE &dbschema..RESPONSE_HISTORY ALTER COLUMN load_dttm SET NOT NULL) BY &database.;*/
	DISCONNECT FROM &database.;
QUIT;

