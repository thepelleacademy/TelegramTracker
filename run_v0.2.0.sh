#!/usr/bin/env sh
# Telegram Ad Tracker launcher (Linux / macOS)
cd "$(dirname "$0")" || exit 1

PY=python3
command -v "$PY" >/dev/null 2>&1 || { echo "python3 not found"; exit 1; }

echo "[*] Installing / checking packages..."
"$PY" -m pip install -q fastapi uvicorn telethon || { echo "[!] pip install failed"; exit 1; }

echo "[*] Starting on http://127.0.0.1:8000"
( sleep 3
  if command -v xdg-open >/dev/null 2>&1; then xdg-open http://127.0.0.1:8000
  elif command -v open >/dev/null 2>&1; then open http://127.0.0.1:8000
  fi ) >/dev/null 2>&1 &

exec "$PY" server_v0.2.0.py
