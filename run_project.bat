@echo off
REM ============================================================
REM  NYC Mobility Intelligence - peluncur Windows (tanpa Docker)
REM  Pemakaian:  run_project.bat setup | check | sample | dev | full | streaming | notebook
REM  Prasyarat : Python 3.10-3.12 dan JDK 17 sudah terpasang (JAVA_HOME terisi)
REM ============================================================
setlocal
cd /d "%~dp0"
set CMD=%1
if "%CMD%"=="" goto help
if "%CMD%"=="setup" goto setup
if "%CMD%"=="check" goto check
if "%CMD%"=="sample" goto sample
if "%CMD%"=="dev" goto dev
if "%CMD%"=="full" goto full
if "%CMD%"=="streaming" goto streaming
if "%CMD%"=="notebook" goto notebook
goto help

:setup
if not exist .venv (
  py -3.11 -m venv .venv 2>nul || py -3.12 -m venv .venv 2>nul || py -3.10 -m venv .venv 2>nul || ( echo Python 3.10-3.12 tidak ditemukan ^& goto err )
)
call .venv\Scripts\activate.bat
python -m pip install --upgrade pip
pip install -r requirements.txt || goto err
python -m ipykernel install --user --name nyc-mobility --display-name "Python (nyc-mobility)"
if not exist .env copy .env.example .env >nul
echo.
echo Setup selesai. Selanjutnya: run_project.bat check
goto end

:check
call .venv\Scripts\activate.bat || goto err
python scripts\env_check.py
goto end

:sample
call .venv\Scripts\activate.bat || goto err
python scripts\run_pipeline.py --profile sample
goto end

:dev
call .venv\Scripts\activate.bat || goto err
python scripts\download_lookup.py
python scripts\run_pipeline.py --profile dev
goto end

:full
call .venv\Scripts\activate.bat || goto err
python scripts\download_lookup.py
python scripts\run_pipeline.py --with-optimization
goto end

:streaming
call .venv\Scripts\activate.bat || goto err
python scripts\run_streaming.py
goto end

:notebook
call .venv\Scripts\activate.bat || goto err
jupyter lab --notebook-dir=notebooks
goto end

:help
echo Pemakaian: run_project.bat [setup^|check^|sample^|dev^|full^|streaming^|notebook]
goto end

:err
echo.
echo [GAGAL] Lihat docs\troubleshooting.md
exit /b 1

:end
endlocal
