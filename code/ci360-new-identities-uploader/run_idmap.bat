@echo off
setlocal

rem ==========================================================================
rem  run_idmap.bat
rem  Runs a SAS program in batch mode from the command line.
rem
rem  Usage:
rem     run_idmap.bat                      (runs the default program below)
rem
rem  Edit the settings in the CONFIGURATION section to match your environment.
rem ==========================================================================

rem ---- CONFIGURATION ------------------------------------------------------
set "SASEXE=C:\Program Files\SASHome\SASFoundation\9.4\sas.exe"
set "SASCFG=C:\Program Files\SASHome\SASFoundation\9.4\sasv9.cfg"

set "PGM_DIR=C:\workspace\360\ci360-extensions-main\code\ci360-new-identities-uploader"
set "LOG_DIR=%PGM_DIR%\logs"

set "DEFAULT_PGM=%PGM_DIR%\idmapping_exec.sas"
rem -------------------------------------------------------------------------

rem Use the program passed as the first argument, otherwise the default
if "%~1"=="" (
    set "SASPGM=%DEFAULT_PGM%"
) else (
    set "SASPGM=%~1"
)

rem ---- Validate inputs ----------------------------------------------------
if not exist "%SASEXE%" (
    echo ERROR: SAS executable not found: "%SASEXE%"
    exit /b 99
)
if not exist "%SASPGM%" (
    echo ERROR: SAS program not found: "%SASPGM%"
    exit /b 98
)
if not exist "%LOG_DIR%" mkdir "%LOG_DIR%"

rem ---- Build a timestamp (YYYY-MM-DD_HH-MM-SS) for the log name -----------
for /f %%t in ('powershell -NoProfile -Command "Get-Date -Format yyyy-MM-dd_HH-mm-ss"') do set "fullstamp=%%t"

rem Log name = program name + timestamp
for %%f in ("%SASPGM%") do set "PGM_NAME=%%~nf"
set "SASLOG=%LOG_DIR%\%PGM_NAME%_%fullstamp%.log"
set "SASLST=%LOG_DIR%\%PGM_NAME%_%fullstamp%.lst"

rem ---- Run SAS ------------------------------------------------------------
echo Running: %SASPGM%
echo Log:     %SASLOG%

"%SASEXE%" -sysin "%SASPGM%" -log "%SASLOG%" -print %SASLST% -config "%SASCFG%" -nosplash -nologo -icon
set "SASRC=%ERRORLEVEL%"

rem ---- Report result ------------------------------------------------------
rem SAS exit codes: 0 = success, 1 = warnings, 2 = errors, 3+ = abort/fatal
if %SASRC%==0 (
    echo SAS completed successfully.
) else if %SASRC%==1 (
    echo SAS completed with WARNINGS. Review the log: "%SASLOG%"
) else (
    echo SAS FAILED with return code %SASRC%. Review the log: "%SASLOG%"
)

endlocal & exit /b %SASRC%