@echo off
net session >nul 2>&1 || (powershell -Command "Start-Process '%~f0' -Verb RunAs" & exit /b)
cd /d "%~dp0"
pip install flask paho-mqtt pyserial scikit-learn numpy
netsh advfirewall firewall add rule name="IVSentinel" dir=in action=allow protocol=TCP localport=1883,5000
echo.
echo Setup done. Turn on Mobile hotspot (2.4 GHz), then double-click start_board.bat
pause
