/******************************************************************************/
/* Copyright 2026, SAS Institute Inc., Cary, NC, USA.  All Rights Reserved.   */
/* SPDX-License-Identifier: Apache-2.0                                        */
/* Modification History                                                       */
/* 11/13/2026 Raja M.                                                         */
/*   Reduce need for customization by infering column names                   */
/*   &db_upload_list. columns set to a length of 50.                          */
/*   When generating csv ensure the missing values are handled correctly      */
/* ****************************************************************************/
/* Create an empty detail table with a stable schema when CI360 has no details. */
%macro _ci360_empty_detail(out=);

	data &out;
		&attribute_len_list.;
		length ci360_detail_message $4000;
		stop;
	run;

%mend;

/* Return an observation count without generating notes for an empty table. */
%macro _ci360_nobs(ds, resultvar);
	%local _dsid _n _rc;
	%let _n=0;
	%let _dsid=%sysfunc(open(&ds,i));

	%if &_dsid %then
		%do;
			%let _n=%sysfunc(attrn(&_dsid,nlobs));
			%let _rc=%sysfunc(close(&_dsid));
		%end;

	%let &resultvar=&_n;
%mend;

/* Download and import one CI360 failed/rejected detail file. */
%macro _ci360_download_detail(
			url=,
			out=,
			file_name=,
			expected_count=0,
			getnames=YES,
			statusvar=
			);
	%local _has_url _http_code _import_syserr;
	%let _has_url=0;
	%let &statusvar=NOT_REQUESTED;
	%_ci360_empty_detail(out=&out);

	/* Determine whether the package returned a usable URL. */
	data _null_;
		length u $32767;
		u=symget('url');

		if not missing(u)
			and upcase(substr(strip(u),1,4)) ne 'URL_'
			and upcase(strip(u)) ne 'RECORD_UNAVAILABLE' then
			call symputx('_has_url',1,'L');
		else call symputx('_has_url',0,'L');
	run;

	%if &_has_url %then
		%do;
			filename _dltemp "&file_name.";
			proc http
				method='GET'
				url=%tslit(%superq(url))
				out=_dltemp;
				%if &sas_log_level. > 3 %then %do;
				debug level=3 output_text;
				%end;
			run;

			/* Review the log for detailed debugging information */
			%if &sas_log_level. > 3 %then %do;
			data _null_;
				infile _dltemp obs=5;
				input;
				put _infile_;
			run;
			%end;

			%let _http_code=&SYS_PROCHTTP_STATUS_CODE;

			%if %sysevalf(&_http_code >= 200 and &_http_code < 300) %then
				%do;
					data &out.;
						&attribute_len_list.;
						&attribute_infmt_list.;
						&attribute_fmt_list.;
						%if %sysfunc(fileexist("&file_name.")) %then %do;
							infile _dltemp delimiter = ',' MISSOVER DSD lrecl=32767 firstobs=2 ;
							input &attribute_input_list. ;
						%end;
					run;

					%let _import_syserr=&syserr;

					%if %sysevalf(&_import_syserr <= 4) %then
						%let &statusvar=DOWNLOADED;
					%else %let &statusvar=CSV_IMPORT_FAILED;
				%end;
			%else
				%do;
					%let &statusvar=HTTP_&_http_code;
				%end;

			filename _dltemp clear;
		%end;
	%else %if %sysevalf(&expected_count > 0) %then
		%let &statusvar=COUNT_REPORTED_BUT_URL_UNAVAILABLE;
	%else %let &statusvar=NO_RECORDS;

%mend;

%macro SendIDMap();
	%local msg recs upload_url import_rc file_count;
	%let rc = 0;
	%let datetimenow=%sysfunc(datetime(), 15.);
	%let datenow=%sysfunc(datepart(&datetimenow.));
	%let expdate = %sysfunc(putn(&datenow., yymmddn8.),8.);
	%let exptime = %sysfunc(compress(%sysfunc(putn(&datetimenow.,tod8.)),":"));
	%let currdttm = &expdate.&exptime.;
	%let failed_csv=%superq(sas_data_dir)/ci360_failed_&currdttm..csv;
	%let rejected_csv=%superq(sas_data_dir)/ci360_rejected_&currdttm..csv;
	%let report_csv=%superq(sas_data_dir)/ci360_import_report_&currdttm..csv;
	%let report_html=%superq(sas_data_dir)/ci360_import_report_&currdttm..html;


%macro CHECK_SQL_ERROR(SQLRC=,MSG=,MSG_FAIL=);
	%if (%eval(&SQLRC <= 4)) %then
		%do;
			%Log(2, %nrstr(%SendIDMap), &MSG, 0);
		%end;
	%else
		%do;
			%let msg = &MSG_FAIL &SQLRC;

			%Log(0, %nrstr(%SendIDMap), **********************************************, 0);
			%log(0, %nrstr(%SendIDMap), Processing failed: &msg.;, 0);
			%Log(0, %nrstr(%SendIDMap), **********************************************, 0);
			%let rc = 0;
		%end;
%mend;

%Log(1, %nrstr(%SendIDMap), **********************************************, 0);
%Log(1, %nrstr(%SendIDMap), Preparing to send IDs to 360 ..., 0);
%Log(1, %nrstr(%SendIDMap), **********************************************, 0);

/* ************************************************************** */

/* CREATE THE UPLOAD FILE
/* ************************************************************** */

/* delete output data sets if they already exist */
PROC DATASETS LIBRARY=WORK NOPRINT NOWARN;
	DELETE idmap_upload existing_file FailedFiles idmap_failures 
			UploadPathResult ci360_import_result ci360_import_report
			ci360_failed ci360_rejected distinct_identities;
QUIT;

%if &sas_create_file %then
	%do;

		PROC SQL NOPRINT;
			/* start by marking all existing pending records as WIP so we know which ones we are working with in case more get added */
			UPDATE &sas_db_libref_idmap..CI360_IDMAP_PENDING 
				SET status='WIP' WHERE status='PENDING';
		QUIT;

		%if (%eval(&SQLRC <= 4)) %then
			%do;
				%Log(2, %nrstr(%SendIDMap), Changed PENDING to WIP., 0);
			%end;
		%else
			%do;
				%let msg = Failed to change the status from PENDING to WIP: &SQLRC;
				%goto exit_end;
			%end;

		PROC SQL NOPRINT;
			/* build the list of IDs to upload based on the WIP records */
			CREATE TABLE work.idmap_upload AS
				SELECT &db_upload_list 
					FROM &sas_db_libref_idmap..CI360_IDMAP_PENDING 
						WHERE status='WIP'
			;
		QUIT;

		data _NULL_;
			if 0 then
				set WORK.idmap_upload nobs=n;
			call symputx('recs',n);
			stop;
		run;

		%if (%eval(&SQLRC <= 4)) %then
			%do;
				%Log(2, %nrstr(%SendIDMap), Successfully downloaded a list of &recs records to be uploaded., 0);
			%end;
		%else
			%do;
				%let msg = Failed to download the list of new IDs to be processed: &SQLRC;
				%goto exit_end;
			%end;

		/* only continue if there were any records this time */
		%if (&recs > 0) %then
			%do;
				%let columns=;
				%let id_count=%sysfunc(countw(%bquote(&db_upload_list), %str(,)));
				%do i=1 %to &id_count.;
					%let keycol = %scan(%bquote(&db_upload_list.), &i);
					%let columns=&columns. &keycol. ;
					%if &i. ne &id_count. %then %do;
						%let columns=&columns. +(-1) ',';
					%end;
				%end;
				/* This approach doesn't add the record delimiter (CRLF) to the final line */
				data _null_;
					file "&sas_upload_file" recfm=n;
					length columns $ 2048;
					set work.idmap_upload;

					if _n_ > 1 then
						put "0A"x;
					put &columns.;
				run;

				%if (%eval((&SYSERR > 0) and not(&SYSERR = 4))) %then
					%do;
						%let msg = Failed to export the file to be uploaded: &SYSERR;
						%goto exit_fail;
					%end;
				%else
					%do;
						%Log(2, %nrstr(%SendIDMap), Succesfully created a list of &recs records to be uploaded., 0);
					%end;
			%end;
	%end;
%else
	%do;

		DATA work.existing_file;
			INFILE "&sas_upload_file";
			INPUT;
		RUN;

		%let recs = &SYSNOBS;

		%if (%eval((&SYSERR > 0) and not(&SYSERR = 4))) %then
			%do;
				%let msg = Failed to read the file to be uploaded: &SYSERR;
				%goto exit_fail;
			%end;
		%else
			%do;
				%Log(2, %nrstr(%SendIDMap), Using existing file with &recs records to be uploaded., 0);
			%end;
	%end;

/* regardless of how we got here, still need to at least have some rows to work with */
%if &recs > 0 %then
	%do;
		/* ************************************************************** */

		/* UPLOAD THE FILE
		/* ************************************************************** */

		/* get the upload URL */
		PROC DS2 NOLIBS CONN="((DRIVER=BASE;CATALOG=&sas_utility_library;SCHEMA=(NAME=&sas_utility_library;PRIMARYPATH={&sas_utility_path/data}));(DRIVER=BASE;CATALOG=WORK;SCHEMA=(NAME=WORK;PRIMARYPATH={%sysfunc(pathname(work))}));)";

			data WORK.UploadPathResult (OVERWRITE=YES);
				declare package &sas_utility_library..CI360Utilities ci360(%tslit(&ci360_env), &api_tenant, &api_agent, &api_secret, &sas_log_level);
				declare varchar(2048) url;

				method run();
					url = ci360.RequestUploadPath('fileTransferLocation');
				end;

			enddata;
		run;

		QUIT;

/* see if that worked */
PROC SQL NOPRINT;
	SELECT 	url
		INTO	:upload_url
			FROM	work.UploadPathResult
				WHERE	url IS NOT NULL;
QUIT;

%let rc = %eval((&SQLOBS = 1) and ((&SQLRC = 0) or (&SQLRC = 4)));

%if (&rc = 0) %then
	%do;
		%let msg = Failed to get the upload URL..;
		%goto exit_fail;
	%end;
%else
	%do;
		%let pos = %eval(%index(%superq(upload_url), ?) - 1);
		%Let pattern = %SysFunc(PRXPARSE(s/(.{&pos}).*/$1/));
		%let upload_url = %sysfunc(PRXCHANGE(&pattern, -1, %superq(upload_url)));

		%Log(3, %nrstr(%SendIDMap), Uploaded URL: %superq(upload_url), 0);
	%end;

/* upload the file to the URL provided */
/* (Dynamic SAS code in order to deal with ampersands in the URL) */
filename ulcode "&sas_upload_code";

data _null_;
	set work.UploadPathResult;
	file ulcode;
	put 'filename upload "&sas_upload_file";';
	put '%let url=%nrstr(' url +(-1) ');';
	put 'proc http';
	put '	url="&url"';
	put '	method="PUT"';
	put '	in=upload;';
	put 'quit;';
run;

%include ulcode;

/* see if that worked */
%let _upload_http = &SYS_PROCHTTP_STATUS_CODE.;
%let rc = %eval(((&SYSERR = 0) or (&SYSERR = 4)) and (&SYS_PROCHTTP_STATUS_CODE = 200));

%if (&rc = 0) %then
	%do;
		%let msg = Failed to upload URL the file to S3: &SYS_PROCHTTP_STATUS_CODE;
		%goto exit_fail;
	%end;

/* complete the import process */
%Log(2, %nrstr(%SendIDMap), Requesting import of uploaded file., 0);

/* Defaults used if the upload itself fails. */
 %local _failed_nobs _rejected_nobs;
%let _import_rc=.;
%let _import_status=.;
%let _failed_url=;
%let _rejected_url=;
%let _rows_received=0;
%let _rows_successful=0;
%let _rows_failed=0;
%let _rows_rejected=0;
%let _rows_not_found=0;
%let _failed_detail_status=NO_RECORDS;
%let _rejected_detail_status=NO_RECORDS;
%_ci360_empty_detail(out=work.ci360_failed);

%_ci360_empty_detail(out=work.ci360_rejected);

proc ds2 nOLIBS
	conn="((DRIVER=BASE;CATALOG=&sas_utility_library;SCHEMA=(NAME=&sas_utility_library;PRIMARYPATH={%superq(sas_utility_path)/data}));(DRIVER=BASE;CATALOG=WORK;SCHEMA=(NAME=WORK;PRIMARYPATH={%sysfunc(pathname(work))}));)";

	data work.ci360_import_result(overwrite=yes);
		declare package &sas_utility_library..CI360Utilities ci360(
			%tslit(%superq(ci360_env)),
			%superq(api_tenant),
			%superq(api_agent),
			%superq(api_secret),
			&&sas_log_level.
			);
		declare int rc intImportDataStatus;
		declare int rowsReceived rowsSuccessful rowsFailed rowsRejected rowsNotFound;
		declare varchar(32767) strFailedURL strRejectedURL;

		method run();
			rc=ci360.ImportData(
			%tslit(%superq(descriptor_name)),
			%tslit(%superq(descriptor_name)),
			%tslit(%superq(upload_url)),
			'upsert',
			0,
			&import_wait_mins,
			intImportDataStatus,
			strFailedURL,
			strRejectedURL
			);
			if rc = 0 then do;
				ci360.GetLastImportCounts(
					rowsReceived,
					rowsSuccessful,
					rowsFailed,
					rowsRejected,
					rowsNotFound
					);
			end;
		end;

	enddata;
run;

quit;

%if %sysfunc(exist(work.ci360_import_result)) %then
	%do;

		proc sql noprint;
			select rc,
				intImportDataStatus,
				strip(strFailedURL),
				strip(strRejectedURL),
				rowsReceived,
				rowsSuccessful,
				rowsFailed,
				rowsRejected,
				rowsNotFound
			into :_import_rc trimmed,
				:_import_status trimmed,
				:_failed_url trimmed,
				:_rejected_url trimmed,
				:_rows_received trimmed,
				:_rows_successful trimmed,
				:_rows_failed trimmed,
				:_rows_rejected trimmed,
				:_rows_not_found trimmed
			from work.ci360_import_result;
		quit;

	%end;
%else
	%do;
		%let _import_rc=2;
		%let _import_status=.;
		%put ERROR: CI360Utilities package execution did not create WORK.CI360_IMPORT_RESULT.;
	%end;

%_ci360_download_detail(
	url=%superq(_failed_url),
	out=work.ci360_failed,
	file_name=%superq(failed_csv),
	expected_count=&_rows_failed,
	getnames=YES,
	statusvar=_failed_detail_status
	);

%_ci360_download_detail(
	url=%superq(_rejected_url),
	out=work.ci360_rejected,
	file_name=%superq(rejected_csv),
	expected_count=&_rows_rejected,
	getnames=YES,
	statusvar=_rejected_detail_status
	);

%_ci360_nobs(work.ci360_failed,_failed_nobs);

%_ci360_nobs(work.ci360_rejected,_rejected_nobs);
%let _end_dttm=%sysfunc(datetime());

/* Build the one-row processing report. */
data work.ci360_import_report;
	length descriptor_name $2048 input_file $2048 upload_name $256;
	length overall_status $40 import_status_description $80;
	length failed_detail_status rejected_detail_status $48;
	length failed_csv rejected_csv report_csv report_html $2048;
	format run_started run_completed datetime20.;
	descriptor_name=symget('descriptor_name');
	input_file=symget('sas_upload_file');
	upload_name=symget('descriptor_name');
	run_started=&datetimenow.;
	run_completed=&_end_dttm.;
	elapsed_seconds=run_completed-run_started;
	upload_http_status=input(symget('_upload_http'),best32.);
	import_rc=input(symget('_import_rc'),best32.);
	import_data_status=input(symget('_import_status'),best32.);
	call symputx('import_rc', import_rc);
	call symputx('import_data_status', import_data_status);
	processed_records=input(symget('_rows_received'),best32.);
	successful_imports=input(symget('_rows_successful'),best32.);
	failed_records=input(symget('_rows_failed'),best32.);
	rejected_records=input(symget('_rows_rejected'),best32.);
	not_found_records=input(symget('_rows_not_found'),best32.);
	unsuccessful_total=sum(failed_records,rejected_records,not_found_records);
	api_total=sum(successful_imports,failed_records,rejected_records,not_found_records);
	counts_reconcile=(processed_records=api_total);
	local_failed_detail_rows=&_failed_nobs;
	local_rejected_detail_rows=&_rejected_nobs;
	failed_detail_status=symget('_failed_detail_status');
	rejected_detail_status=symget('_rejected_detail_status');
	select (import_data_status);
		when (0) import_status_description='Imported: no download detail URLs';
		when (1) import_status_description='Imported: failed-record detail available';
		when (2) import_status_description='Imported: rejected-record detail available';
		when (3) import_status_description='Imported: failed and rejected details available';
		when (4) import_status_description='Import validation failed';
		when (5) import_status_description='Data processing failed';
		when (6) import_status_description='Identity processing failed';
		when (7) import_status_description='Targeting data processing failed';
		when (8) import_status_description='Timed out waiting for import';
		when (9) import_status_description='Import job URL was not returned';
		when (10) import_status_description='Descriptor was not found';
		otherwise import_status_description='ImportData was not called or returned no status';
	end;

	call symputx('import_status_description', import_status_description);

	if import_rc ne 0 then
		overall_status='IMPORT_FAILED';
	else if unsuccessful_total > 0 then
		overall_status='COMPLETED_WITH_EXCEPTIONS';
	else overall_status='SUCCESS';
	successful_completion=(overall_status='SUCCESS');
	failed_csv="%superq(failed_csv)";
	rejected_csv="%superq(rejected_csv)";
	report_csv="%superq(report_csv)";
	report_html="%superq(report_html)";
	label processed_records='Records received/processed by CI360'
		successful_imports='Successful imports'
		failed_records='Failed records'
		rejected_records='Rejected records'
		not_found_records='Not-found records'
		counts_reconcile='API counts reconcile'
		successful_completion='Successful completion (no exceptions)';
run;

/* Persist summary and detail extracts in the designated directory. */

proc export data=work.ci360_import_report
	outfile="%superq(report_csv)"
	dbms=csv replace;
run;
/*
title "CI360 Identity Import Report";
title2 "Descriptor: %superq(descriptor_name)";

proc print data=work.ci360_import_report noobs label;
	var run_started run_completed overall_status import_status_description
		processed_records successful_imports failed_records rejected_records
		not_found_records counts_reconcile failed_detail_status
		rejected_detail_status;
run;

title;
title2;
*/
%if %upcase(%superq(make_html))=YES %then
	%do;
		ods listing close;
		ods html5
			file="%superq(report_html)"
			style=HTMLBlue;
		title "CI360 Identity Import Report";
		title2 "Descriptor: %superq(descriptor_name)";

		proc print data=work.ci360_import_report noobs label;
			var run_started run_completed elapsed_seconds overall_status
				import_status_description processed_records successful_imports
				failed_records rejected_records not_found_records counts_reconcile
				local_failed_detail_rows local_rejected_detail_rows
				failed_detail_status rejected_detail_status;
		run;

		title;
		title2;
		ods html5 close;
		ods listing; 
	%end;

%put NOTE: Report dataset: WORK.CI360_IMPORT_REPORT;
%put NOTE: Failed details: WORK.CI360_FAILED;
%put NOTE: Rejected details: WORK.CI360_REJECTED;

proc sql noprint;
	create table distinct_identities as
		SELECT distinct subject_id
			FROM &MTABLE.;
quit;

Title Pre-update;
proc sql number noprint;
	select status, count(*)
	from &sas_db_libref_idmap..CI360_IDMAP_PENDING 
	group by status
	order by status;
quit;

%CHECK_SQL_ERROR(SQLRC=&SQLRC.,MSG='Succesfully created table.',MSG_FAIL='Failed created table:');

%if (&import_rc ne 0) %then    /* This code means entire data is rejected */
	%do;
		/* populate the table of failures */
		proc append base=work.idmap_failures data=distinct_identities;
		run;

		/* anyone in the list of failures needs to change status */
		PROC SQL feedback;
			describe table work.idmap_failures;
			UPDATE &sas_db_libref_idmap..CI360_IDMAP_PENDING
				SET status = "&import_status_description."
					WHERE status='WIP' AND
						subject_id IN (	SELECT distinct subject_id
										FROM &idmap_source_vw);
		QUIT;
		%CHECK_SQL_ERROR(SQLRC=&SQLRC.,MSG='Succesfully updated status WIP records before download.',MSG_FAIL='Failed to update status WIP records before download:');
		%goto exit_fail;
	%end;
%else %if (&import_rc = 0) %then
	%do;
		%if &import_data_status = 1 or &import_data_status = 3 %then
			%do;
				/*IF DOWNLOAD FAILED OR REJECTED + FAILED*/
				/*download failed + populate idmap_failed*/
				PROC SQL feedback;
					describe table work.CI360_FAILED;
					UPDATE &sas_db_libref_idmap..CI360_IDMAP_PENDING
						SET status = "&import_status_description."
							WHERE status='WIP' AND
								subject_id IN (SELECT subject_id FROM work.CI360_FAILED);
				QUIT;

				%CHECK_SQL_ERROR(SQLRC=&SQLRC.,MSG='Succesfully updated status WIP records after download.',MSG_FAIL='Failed to update WIP records after download:');
			%end;
		%else %if &import_data_status = 2 or &import_data_status = 3 %then
			%do;
				/*IF DOWNLOAD REJECTED OR REJECTED + FAILED*/
				/*download rejected + populate idmap_rejected*/
				PROC SQL feedback;
					describe table work.CI360_REJECTED;
					UPDATE &sas_db_libref_idmap..CI360_IDMAP_PENDING 
						SET status = "&import_status_description."
							WHERE status='WIP' AND
								subject_id IN (SELECT subject_id FROM work.CI360_REJECTED);
				QUIT;

				%CHECK_SQL_ERROR(SQLRC=&SQLRC.,MSG='Succesfully updated status WIP records after download.',MSG_FAIL='Failed to update WIP records after download:');
			%end;

		%let importDataStatusDesc = IMPORTED;
	%end;
%else
	%do;
		%let importDataStatusDesc = FAILED;
	%end;

Title Post-update1;
proc sql number noprint;
	select status, count(*)
	from &sas_db_libref_idmap..CI360_IDMAP_PENDING 
	group by status
	order by status;
quit;

%if %symexist(importDataStatusDesc) %then %do;
PROC SQL feedback;
	UPDATE &sas_db_libref_idmap..CI360_IDMAP_PENDING 
		SET status = "&importDataStatusDesc."
			WHERE status='WIP' AND
				subject_id IN (SELECT subject_id FROM work.distinct_identities) and
				subject_id not IN (SELECT subject_id FROM work.CI360_REJECTED) and
				subject_id not IN (SELECT subject_id FROM work.CI360_FAILED)
	;
QUIT;

%CHECK_SQL_ERROR(SQLRC=&SQLRC.,MSG='Succesfully updated status WIP records.',MSG_FAIL='Failed to update WIP records:');
%end;
Title Post-update2;
proc sql number noprint;
	select status, count(*)
	from &sas_db_libref_idmap..CI360_IDMAP_PENDING 
	group by status
	order by status;
quit;
PROC SQL feedback;
	INSERT INTO &sas_db_libref_idmap..CI360_IDMAP_PROCESSED	(&db_upload_list.,processed_dttm,status)
		SELECT	&db_upload_list.,
			datetime(),
			status
		FROM	&sas_db_libref_idmap..CI360_IDMAP_PENDING
			WHERE status <> 'WIP';
	;
QUIT;

/*	%IF findw(importDataStatusDesc,'FAILED') OR findw(importDataStatusDesc,'REJECTED') %THEN %DO;
%send_email(FLAG=RED,MSG=RECORD IDENTITY FAILED OR REJECTED);
%END;
%ELSE %DO;
%send_email(FLAG=GREEN,MSG=RECORD IDENTITY UPLOADED WITH SUCCESS);
%END;
*/
%CHECK_SQL_ERROR(SQLRC=&SQLRC.,MSG='Succesfully inserted rows not WIP.',MSG_FAIL='Failed to insert rows not WIP:');

PROC SQL feedback;
	DELETE FROM &sas_db_libref_idmap..CI360_IDMAP_PENDING
		WHERE status <> 'WIP';
	;
QUIT;
Title Post-cleanup;
proc sql number noprint;  /* Turned off display...as this has limited value */
	select status, count(*)
	from &sas_db_libref_idmap..CI360_IDMAP_PENDING 
	group by status
	order by status;
quit;

%CHECK_SQL_ERROR(SQLRC=&SQLRC.,MSG='Succesfully removed rows not WIP.',MSG_FAIL='Failed to remove rows not WIP:');
	%end;
%else
	%do;
		%put NOTE: No records to process.;
	%end;

%do i = 0 %to %eval(&group_count);
	%if %sysfunc(exist(&sas_db_libref_idmap..MGRP&i)) %then %do;
		PROC SQL;
			DROP TABLE &sas_db_libref_idmap..MGRP&i;
		QUIT;
	%end;
%end;

%Log(1, %nrstr(%SendIDMap), **********************************************, 0);
%Log(1, %nrstr(%SendIDMap), Completed successfully, 0);
%Log(1, %nrstr(%SendIDMap), **********************************************, 0);
%let rc = 1;
%goto exit_end;

%exit_fail:
%Log(0, %nrstr(%SendIDMap), **********************************************, 0);
%log(0, %nrstr(%SendIDMap), Processing failed: &msg.;, 0);
%Log(0, %nrstr(%SendIDMap), **********************************************, 0);
%let rc = 0;

%exit_end:
%mend;