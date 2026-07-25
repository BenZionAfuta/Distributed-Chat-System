@echo off
title Stop Distributed Chat System

echo ==========================================
echo Stopping Distributed Chat System
echo ==========================================
echo.

echo Closing chat server windows...

taskkill /FI "WINDOWTITLE eq Distributed Chat - Server 5001*" /T /F >nul 2>&1
taskkill /FI "WINDOWTITLE eq Distributed Chat - Server 5002*" /T /F >nul 2>&1
taskkill /FI "WINDOWTITLE eq Distributed Chat - Server 5003*" /T /F >nul 2>&1

echo Closing chat client windows...

taskkill /FI "WINDOWTITLE eq Chat Client - Ben*" /T /F >nul 2>&1
taskkill /FI "WINDOWTITLE eq Chat Client - Paz*" /T /F >nul 2>&1
taskkill /FI "WINDOWTITLE eq Chat Client - Muhammad*" /T /F >nul 2>&1

echo Stopping ZooKeeper container...

docker stop distributed-chat-zookeeper >nul 2>&1

echo.
echo ==========================================
echo Distributed Chat System was stopped.
echo ==========================================
echo.

pause