cd /d %~dp0

@echo.
@echo Setting up CI360 UDM Excel Downloader
@echo.
python --version
@IF ERRORLEVEL 1 (
  @echo ERROR: Python is not installed or not on PATH.
  @pause
  exit /b
)
where python

@IF EXIST venv (
  @echo.
  @echo =======================================
  @echo Deleting existing virtual environment..
  @echo =======================================
  rmdir /q /s venv
)

@echo.
@echo ===================================
@echo Creating new virtual environment..
@echo ===================================
python -m venv venv
@IF ERRORLEVEL 1 (
  @echo ERROR: Failed to create virtual environment.
  @pause
  exit /b
)

@echo.
@echo ================================
@echo Installing dependencies..
@echo ================================
venv\Scripts\python.exe -m pip install --upgrade pip
venv\Scripts\python.exe -m pip install -r requirements.txt
@IF ERRORLEVEL 1 (
  @echo ERROR: Failed to install dependencies.
  @pause
  exit /b
)

@IF NOT EXIST .env (
  copy .env.example .env >nul
  @echo Created config file '.env'.
)

@echo.
@echo ================================================================
@echo Setup completed successfully.
@echo.
@echo Enter gateway host, tenant ID and secret in the config file '.env'.
@echo Use a text editor such as Notepad. Make sure the file keeps the name '.env'.
@echo ================================================================
@echo.
@pause
