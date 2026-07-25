@echo off
title Distributed Chat System Launcher

cd /d "%~dp0"

echo ==========================================
echo Starting Distributed Chat System
echo ==========================================
echo.

echo Checking Python...

py --version >nul 2>&1

if errorlevel 1 (
    echo.
    echo ERROR: Python is not installed.
    echo Install Python 3 and select Add Python to PATH.
    echo.
    pause
    exit /b
)

echo Python is installed.
echo.

if not exist ".\venv\Scripts\python.exe" (
    echo Creating Python virtual environment...

    py -m venv venv

    if errorlevel 1 (
        echo.
        echo ERROR: Could not create virtual environment.
        echo.
        pause
        exit /b
    )

    echo Virtual environment created.
    echo.
)

echo Checking required Python packages...

.\venv\Scripts\python.exe -c "import kazoo" >nul 2>&1

if errorlevel 1 (
    echo Installing required Python packages...

    .\venv\Scripts\python.exe -m pip install -r requirements.txt

    if errorlevel 1 (
        echo.
        echo ERROR: Could not install Python packages.
        echo.
        pause
        exit /b
    )
)

echo Python packages are ready.
echo.

echo Checking Docker...

docker info >nul 2>&1

if errorlevel 1 (
    echo.
    echo ERROR: Docker Desktop is not installed or not running.
    echo Open Docker Desktop and try again.
    echo.
    pause
    exit /b
)

echo Docker is running.
echo.

echo Checking ZooKeeper container...

docker inspect distributed-chat-zookeeper >nul 2>&1

if errorlevel 1 (
    echo ZooKeeper container does not exist.
    echo Downloading and creating ZooKeeper...

    docker run -d --name distributed-chat-zookeeper -p 2181:2181 zookeeper:3.9.5

    if errorlevel 1 (
        echo.
        echo ERROR: Could not create ZooKeeper container.
        echo.
        pause
        exit /b
    )

    timeout /t 7 /nobreak >nul
) else (
    echo Starting ZooKeeper...

    docker start distributed-chat-zookeeper >nul
    timeout /t 5 /nobreak >nul
)

echo ZooKeeper is running on localhost:2181.
echo.

echo Starting server 5001...

start "Distributed Chat - Server 5001" cmd /k ^
    ".\venv\Scripts\python.exe server_node.py 5001"

timeout /t 2 /nobreak >nul

echo Starting server 5002...

start "Distributed Chat - Server 5002" cmd /k ^
    ".\venv\Scripts\python.exe server_node.py 5002"

timeout /t 2 /nobreak >nul

echo Starting server 5003...

start "Distributed Chat - Server 5003" cmd /k ^
    ".\venv\Scripts\python.exe server_node.py 5003"

echo.
echo ==========================================
echo The distributed chat system is running.
echo ==========================================
echo.
echo Server 1: localhost:5001
echo Server 2: localhost:5002
echo Server 3: localhost:5003
echo ZooKeeper: localhost:2181
echo.
pause