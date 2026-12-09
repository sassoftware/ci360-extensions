/*
 * Copyright © 2026, SAS Institute Inc., Cary, NC, USA. All Rights Reserved.
 * SPDX-License-Identifier: Apache-2.0
 */

/* ===================================================== */
/* REQUIRED CI360 STORED PROCESS START                   */
/* ===================================================== */
%stpbegin;

filename outdata temp lrecl=32767;
%binary_file_copy_cust(infile=livedata, outfile=outdata);
%include outdata;
filename outdata clear;

%maspinit;


/* ===================================================== */
/* CI360 EVENT HEADER                                    */
/* ===================================================== */

filename resp temp;
filename hdr temp;

data _null_;
    file hdr;
    put 'Content-Type: application/json';
    put 'Authorization: Bearer enter_token_here'; /* ADD TOKEN HERE */
run;


/* ===================================================== */
/* PREPARE SOURCE DATA                                   */
/* ===================================================== */

data source_data2;
    length item_detail $50;
    set work.source_data;

    if primary_detail ne "" then item_detail=primary_detail;
    else item_detail=secondary_detail;
run;


/* Sort data by subject, group and item */

proc sort data=source_data2;
    by SubjectID GroupName item_detail;
run;


/* ===================================================== */
/* BUILD HTML DETAIL                                     */
/* ===================================================== */

data source_data3;
    length aux_detail $500;
    retain aux_detail aux_value;
    set source_data2;
    by SubjectID GroupName item_detail;

    aux_value=compress(put(ItemValue,comma12.));

    if first.GroupName then do;
        change=1;
        aux_detail=
"&lt;tr&gt;&lt;td&gt;"||trim(item_detail)||"&lt;/td&gt;&lt;td&gt;USD "||trim(aux_value)||
"&lt;/td&gt;&lt;/tr&gt;";
    end;
    else do;
        aux_detail=
trim(aux_detail)||
"&lt;tr&gt;&lt;td&gt;"||trim(item_detail)||"&lt;/td&gt;&lt;td&gt;USD "||trim(aux_value)||
"&lt;/td&gt;&lt;/tr&gt;";
    end;

    if last.GroupName then output;
run;


/* ===================================================== */
/* CREATE EVENT TABLE                                    */
/* ===================================================== */

data events
    (keep=subject_id Email Detail_html GroupName TotalValue EventDate);

    set source_data3(rename=(aux_detail=Detail_html));
    subject_id=SubjectID;
run;


/* Count the number of events */

proc sql noprint;
    select count(*) into :n trimmed
    from events;
quit;


/* ===================================================== */
/* SEND EVENTS                                           */
/* ===================================================== */

%macro send;


/* Loop through event records */

%do i = 1 %to &n;


/* Create JSON payload */

data _null_;
    set events(firstobs=&i obs=&i);

    call symputx('subject_id', strip(subject_id));
    call symputx('Email', strip(Email));
    call symputx('Detail', strip(Detail_html));
    call symputx('GroupName', strip(GroupName));
    call symputx('TotalValue', strip(TotalValue));
    call symputx('EventDate', strip(EventDate));

    %put SUBJECT=&subject_id;
    %put EMAIL=&Email;
    %put GROUP=&GroupName;
    %put TOTAL_VALUE=&TotalValue;
    %put EVENT_DATE=&EventDate;


filename body temp;

data _null_;
    file body lrecl=32767;

    put '{';
    put '"eventName": "ENTER_EVENT_NAME",';
    put '"applicationId": "ENTER_APPLICATION_ID",'; /* ADD APPLICATION ID HERE */
    put '"subject_id": "' "&subject_id" '",';
    put '"Email": "' "&Email" '",';
    put '"Detail": "' "&Detail" '",';
    put '"GroupName": "' "&GroupName" '",';
    put '"TotalValue": "' "&TotalValue" '",';
    put '"EventDate": "' "&EventDate" '"';
    put '}';
run;


/* Write generated JSON to the SAS log */

data _null_;
    infile body;
    input;
    putlog _infile_;
run;


/* Send event to CI360 */

proc http
    url="URL_TENANT/marketingGateway/events" /* ADD URL TENANT HERE */
    method="POST"
    in=body
    headerin=hdr
    out=resp
    ct="application/json";
    debug level=2;
run;


/* Write HTTP response status to the SAS log */

%put HTTP_CODE=&SYS_PROCHTTP_STATUS_CODE;
%put HTTP_PHRASE=&SYS_PROCHTTP_STATUS_PHRASE;

%end;

%mend send;

%send;


/* ===================================================== */
/* REQUIRED CI360 STORED PROCESS END                     */
/* ===================================================== */

/* Minimal output table required by CI360 */

data &outTable;
    set events;
run;

%macount(&outTable);
%mastatus(&_stpwork.status.txt);

%stpend;