/*-----------------------------------------------------------------------------
 Copyright © 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.
 SPDX-License-Identifier: Apache-2.0
-----------------------------------------------------------------------------*/
/* Modification History                                                       */
/* 11/13/2026:  Reduce customization need by inferring attribute name/length  */
/*               as setup in initialize_parameters.sas                        */
/* ****************************************************************************/

%macro check_tables_ddl();

	proc sql noprint;
	    select count(*) into :lib_assigned
	    from dictionary.libnames
	    where upcase(libname) = %tslit(%upcase(&sas_db_libref_idmap.))
	;
	quit;
	%if &lib_assigned. le 0 %then %do;
		%put ERROR: The idmap_source_vw=&idmap_source_vw. did not contain a fully qualified view/table name;
		%abort cancel;
	%end;
	%if &idmap_vw_libname. eq %then %do;
		%put ERROR: The libname for the tables CI360_IDMAP_PENDING/CI360_IDMAP_PROCESSED was not specified;
		%abort cancel;
	%end;
	proc sql noprint;
	    select count(*) into :lib_assigned
	    from dictionary.libnames
	    where upcase(libname) = %tslit(%upcase(&idmap_vw_libname.))
	;
	quit;
	%if &lib_assigned. le 0 %then %do;
		%put ERROR: The libname specified in &idmap_source_vw.  was not assigned;
		%abort cancel;
	%end;


    /* Creating CI360_IDMAP_PENDING table with sample data */
    %if not %member_exists(&sas_db_libref_idmap..CI360_IDMAP_PENDING) %then %do;
        data &sas_db_libref_idmap..CI360_IDMAP_PENDING;
			&attribute_len_list.;
            length added_dttm 8 status $100;
            format added_dttm DATETIME20.3;   
            stop;
        run;

    %end; 

    /* Creating CI360_IDMAP_PROCESSED table with sample data */   
    %if not %member_exists(&sas_db_libref_idmap..CI360_IDMAP_PROCESSED) %then %do;
        data &sas_db_libref_idmap..CI360_IDMAP_PROCESSED;
			&attribute_len_list.;
            length 	processed_dttm 8 
					status $100;
            format processed_dttm DATETIME20.3;          
            stop;
        run;

    %end; 


%mend check_tables_ddl;