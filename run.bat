@echo off
title StreamTranslate
color 0B
cd /d "%~dp0"
echo.
echo  ╔══════════════════════════════════════╗
echo  ║        StreamTranslate v1.0          ║
echo  ║   Real-time Spanish → English        ║
echo  ╚══════════════════════════════════════╝
echo.

:: Check Python
where python >nul 2>&1
if %errorlevel% neq 0 (
    echo  [ERROR] Python not found. Install Python 3.10+ and add to PATH.
    pause
    exit /b 1
)

:: Install dependencies if not already done
if not exist ".deps_installed" (
    echo  [SETUP] Installing dependencies...
    pip install -r requirements.txt
    if %errorlevel% neq 0 (
        echo  [ERROR] Failed to install dependencies.
        pause
        exit /b 1
    )
    echo installed > .deps_installed
    echo  [SETUP] Dependencies installed!
)

:: Check config
if not exist "config.json" (
    echo  [INFO] No config.json — first launch will create it with empty defaults.
    echo         Edit config.json with your API keys, then restart. See README.md
)

echo  [INFO] Starting StreamTranslate...
echo  [INFO] Dashboard:  http://localhost:5000
echo  [INFO] OBS Overlay: http://localhost:5000/overlay
echo.

python app.py

pause
