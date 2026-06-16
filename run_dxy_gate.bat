@echo off
REM ============================================================
REM  run_dxy_gate.bat - Runs the DXY Gate for today's date
REM  Use this in Windows Task Scheduler.
REM ============================================================

cd /d "%~dp0"

REM Use the project's virtual environment Python
call "%~dp0venv\Scripts\python.exe" "%~dp0dxy_gate.py" >> "%~dp0logs\dxy_gate.log" 2>&1

REM Exit with the script's exit code so Task Scheduler can detect failures
exit /b %ERRORLEVEL%
