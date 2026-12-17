/*******************************************************************************/
/* Copyright(c) 2025, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved. */
/* SPDX-License-Identifier: Apache-2.0                                         */
/* *****************************************************************************/

PROC SQL;
CONNECT TO &database. (&sql_passthru_connection);
   EXECUTE (ALTER TABLE &dbschema..DAILY_USAGE  ADD ae_destinations_total_id_cnt  numeric  NULL) BY &database.;
   EXECUTE (ALTER TABLE &dbschema..DAILY_USAGE  ADD ae_destinations_total_row_cnt  numeric  NULL) BY &database.;
DISCONNECT FROM &database.;
QUIT;
%err_check (Failed to alter Table: DAILY_USAGE ,DAILY_USAGE );

PROC SQL;
CONNECT TO &database. (&sql_passthru_connection);
   EXECUTE (ALTER TABLE &dbschema..DIRECT_CONTACT  ADD journey_id  varchar(36)  NULL) BY &database.;
   EXECUTE (ALTER TABLE &dbschema..DIRECT_CONTACT  ADD journey_occurence_id  varchar(36)  NULL) BY &database.;
DISCONNECT FROM &database.;
QUIT;
%err_check (Failed to alter Table: DIRECT_CONTACT ,DIRECT_CONTACT );

PROC SQL;
CONNECT TO &database. (&sql_passthru_connection);
   EXECUTE (ALTER TABLE &dbschema..EMAIL_SEND  ADD optout_shortcode  varchar(16)  NULL) BY &database.;
   EXECUTE (ALTER TABLE &dbschema..EMAIL_SEND  ADD tracking_disabled  char(1)  NULL) BY &database.;
DISCONNECT FROM &database.;
QUIT;
%err_check (Failed to alter Table: EMAIL_SEND ,EMAIL_SEND );

PROC SQL;
CONNECT TO &database. (&sql_passthru_connection);
   EXECUTE (ALTER TABLE &dbschema..JOURNEY_ENTRY  ADD segment_id  varchar(36)  NULL) BY &database.;
DISCONNECT FROM &database.;
QUIT;
%err_check (Failed to alter Table: JOURNEY_ENTRY ,JOURNEY_ENTRY );

PROC SQL;
CONNECT TO &database. (&sql_passthru_connection);
   EXECUTE (ALTER TABLE &dbschema..JOURNEY_EXIT  ADD segment_id  varchar(36)  NULL) BY &database.;
DISCONNECT FROM &database.;
QUIT;
%err_check (Failed to alter Table: JOURNEY_EXIT ,JOURNEY_EXIT );

PROC SQL;
CONNECT TO &database. (&sql_passthru_connection);
   EXECUTE (ALTER TABLE &dbschema..JOURNEY_NODE_ENTRY  ADD segment_id  varchar(36)  NULL) BY &database.;
DISCONNECT FROM &database.;
QUIT;
%err_check (Failed to alter Table: JOURNEY_NODE_ENTRY ,JOURNEY_NODE_ENTRY );

PROC SQL;
CONNECT TO &database. (&sql_passthru_connection);
   EXECUTE (ALTER TABLE &dbschema..JOURNEY_SUPPRESSION  ADD segment_id  varchar(36)  NULL) BY &database.;
DISCONNECT FROM &database.;
QUIT;
%err_check (Failed to alter Table: JOURNEY_SUPPRESSION ,JOURNEY_SUPPRESSION );

PROC SQL;
CONNECT TO &database. (&sql_passthru_connection);
   EXECUTE (ALTER TABLE &dbschema..MD_BUSINESS_CONTEXT  ADD enable_billing  char(1)  NULL) BY &database.;
DISCONNECT FROM &database.;
QUIT;
%err_check (Failed to alter Table: MD_BUSINESS_CONTEXT ,MD_BUSINESS_CONTEXT );

PROC SQL;
CONNECT TO &database. (&sql_passthru_connection);
   EXECUTE (ALTER TABLE &dbschema..MD_BUSINESS_CONTEXT_ALL  ADD enable_billing  char(1)  NULL) BY &database.;
DISCONNECT FROM &database.;
QUIT;
%err_check (Failed to alter Table: MD_BUSINESS_CONTEXT_ALL ,MD_BUSINESS_CONTEXT_ALL );

PROC SQL;
CONNECT TO &database. (&sql_passthru_connection);
   EXECUTE (ALTER TABLE &dbschema..MONTHLY_USAGE  ADD ae_destinations_total_id_cnt  numeric  NULL) BY &database.;
   EXECUTE (ALTER TABLE &dbschema..MONTHLY_USAGE  ADD ae_destinations_total_row_cnt  numeric  NULL) BY &database.;
DISCONNECT FROM &database.;
QUIT;
%err_check (Failed to alter Table: MONTHLY_USAGE ,MONTHLY_USAGE );

PROC SQL;
CONNECT TO &database. (&sql_passthru_connection);
   EXECUTE (ALTER TABLE &dbschema..ORDER_DETAILS  ADD row_no  numeric  NULL) BY &database.;
DISCONNECT FROM &database.;
QUIT;
%err_check (Failed to alter Table: ORDER_DETAILS ,ORDER_DETAILS );
