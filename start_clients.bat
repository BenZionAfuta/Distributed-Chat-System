@echo off
title Distributed Chat Client Launcher

cd /d "%~dp0"

echo Starting three chat clients...
echo.

start "Chat Client - Ben" cmd /k ^
    ".\venv\Scripts\python.exe client.py 5001 Ben"

timeout /t 1 /nobreak >nul

start "Chat Client - Paz" cmd /k ^
    ".\venv\Scripts\python.exe client.py 5002 Paz"

timeout /t 1 /nobreak >nul

start "Chat Client - Muhammad" cmd /k ^
    ".\venv\Scripts\python.exe client.py 5003 Muhammad"

echo.
echo Three clients were started.
echo.
pause