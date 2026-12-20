@echo off
cd /d "%~dp0"
start "Mosquitto" cmd /k ""C:\Program Files (x86)\Mosquitto\mosquitto.exe" -v -c mosquitto.conf"
timeout /t 2 >nul
start "IV-Sentinel" cmd /k python app.py
timeout /t 2 >nul
start "Mock" cmd /k python mock_node.py
