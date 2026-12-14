@echo off
cd /d %~dp0

echo Downloading CI360 UDM data...

IF NOT EXIST venv (
  echo ERROR: Environment not set up. Please run setup.bat first.
  pause
  exit /b
)

venv\Scripts\python.exe download.py

IF ERRORLEVEL 1 (
  echo ERROR: Download failed.
  pause
  exit /b
)

echo Done.
pause
