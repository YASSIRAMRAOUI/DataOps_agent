@echo off
cd /d Y:\Projects\dataops-agent
call .\venv\Scripts\activate.bat
python agent\agent.py
pause