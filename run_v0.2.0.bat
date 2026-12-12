@echo off
title Telegram Ad Tracker
cd /d "%~dp0"

where python >nul 2>nul
if errorlevel 1 (
  echo [!] Python was not found. Install it from python.org and tick "Add Python to PATH".
  pause
  exit /b 1
)

echo [*] Installing / checking packages...
python -m pip install -q fastapi uvicorn telethon
if errorlevel 1 (
  echo [!] Package installation failed.
  pause
  exit /b 1
)

echo [*] Starting on http://127.0.0.1:8000
start "" /min cmd /c "timeout /t 3 /nobreak >nul & start http://127.0.0.1:8000"
python server_v0.2.0.py
pause
