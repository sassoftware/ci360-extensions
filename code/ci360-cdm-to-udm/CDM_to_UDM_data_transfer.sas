/*******************************************************************************/
/* Copyright(c) 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved. */
/* SPDX-License-Identifier: Apache-2.0                                         */
/* *****************************************************************************/
/* CDM to UDM data transfer for CONTACT_HISTORY and RESPONSE_HISTORY           */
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
   EXECUTE (
		insert into &dbschema..contact_history (
		    contact_id,
			response_tracking_cd,
		    load_dttm,
		    contact_dttm_tz,
		    contact_dttm,
		    contact_nm,
		    identity_id,
		    context_val,
		    context_type_nm,
		    control_group_flg,
		    audience_id,
			aud_occurrence_id,
		    journey_id,
		    journey_occurrence_id
		)
		select
		    src.contact_id,
		    src.rtc_id,
		    src.updated_dttm,
		    src.contact_dttm_tz,
		    src.contact_dttm,
		    src.contact_nm,
		    src.identity_id,
		    src.context_val,
		    src.context_type_nm,
			src.control_group_flg,
		    src.audience_id,
			src.audience_occur_id,
		    src.journey_id,
		    src.journey_occurrence_id
		from &dbschema..cdm_contact_history src
		where not exists (select 1
		    from &dbschema..contact_history tgt
		    where tgt.contact_id = src.contact_id
		)
	) BY &database.;
   DISCONNECT FROM &database.;
QUIT;


PROC SQL ;
   CONNECT TO &database. (&sql_passthru_connection.);
   EXECUTE (
		insert into &dbschema..response_history (
		    response_id,
			response_tracking_cd,
		    load_dttm,
		    response_dttm,
		    response_dttm_tz,
		    response_nm,
		    response_channel_nm,
		    identity_id,
		    context_val,
		    context_type_nm,
		    properties_map_doc,
		    audience_id,
			aud_occurrence_id
		)
		select
		    src.response_id,
		    src.rtc_id,
		    src.updated_dttm,
		    src.response_dttm,
		    src.response_dttm_tz,
		    src.response_cd,
		    src.response_channel_cd,
		    src.identity_id,
		    src.context_val,
		    src.context_type_nm,
		    src.properties_map_doc,
		    src.audience_id,
		    src.audience_occur_id
		from &dbschema..cdm_response_history src
		where not exists (
		    select 1
		    from &dbschema..response_history tgt
		    where tgt.response_id = src.response_id
		)
	) BY &database.;
   DISCONNECT FROM &database.;
QUIT;
