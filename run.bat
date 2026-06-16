@echo off
title Disaster Response Platform

echo.
echo  ================================================
echo   India Disaster Response Platform
echo   Databricks Healthcare Coverage Analysis
echo  ================================================
echo.

cd /d "%~dp0"

REM Check if Python is available
python --version >nul 2>&1
if errorlevel 1 (
    echo  ERROR: Python not found. Please install Python 3.8+
    pause
    exit /b 1
)

REM Install dependencies silently if not present
python -c "import flask, flask_cors" >nul 2>&1
if errorlevel 1 (
    echo  Installing required packages...
    pip install flask flask-cors --quiet
)

echo  Starting pipeline server...
echo.

REM Open browser after 2-second delay in background
start /b cmd /c "timeout /t 2 /nobreak >nul && start http://localhost:5000"

REM Run Flask (blocking — keeps this window as the server console)
python server.py
