/*-----------------------------------------------------------------------------
 Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
 SPDX-License-Identifier: Apache-2.0
-----------------------------------------------------------------------------*/

/*======================================================================*/
/* Customize the schema and libname statement for your database         */
/*======================================================================*/
%let sas_db_libref_idmap=idmapdb;   /* Schema name */
LIBNAME idmaplib SQLSVR  Datasrc=SQLSvr  SCHEMA=&sas_db_libref_idmap.  
	AUTHDOMAIN=SQLServerAuth;

PROC SQL noerrorstop;
	CONNECT using idmaplib as sqlsvr;
	EXECUTE  (
		CREATE TABLE &sas_db_libref_idmap..CI360_IDMAP_PENDING
			(
			subject_id			VARCHAR(50) NOT NULL ,
			login_id 			VARCHAR(50)  ,
			added_dttm			DATETIME2(3) NOT NULL ,
			status				VARCHAR(100) NULL
			)
	) by sqlsvr;
	EXECUTE (
		CREATE TABLE &sas_db_libref_idmap..CI360_IDMAP_PROCESSED
			(
			subject_id			VARCHAR(50) NOT NULL ,
			login_id 			VARCHAR(50)  ,
			processed_dttm		DATETIME2(3) NOT NULL,
			status				VARCHAR(100) NULL
			)
	) by sqlsvr;
	EXECUTE (
		ALTER TABLE &sas_db_libref_idmap..CI360_IDMAP_PENDING 
			ADD CONSTRAINT CI360_IDMAP_PENDING_PK PRIMARY KEY (subject_id ASC)
	) by sqlsvr;

	EXECUTE (
		CREATE UNIQUE INDEX subject_id 
			ON &sas_db_libref_idmap..CI360_IDMAP_PENDING (subject_id ASC)
	) by sqlsvr;
	EXECUTE (
		CREATE INDEX subject_id 
			ON &sas_db_libref_idmap..CI360_IDMAP_PROCESSED (subject_id ASC)
	) by sqlsvr;


	DISCONNECT 
		FROM sqlsvr;

QUIT;