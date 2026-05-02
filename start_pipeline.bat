@echo off
cd /d Y:\Projects\dataops-agent
call .\venv\Scripts\activate.bat
python pipeline\pipeline.py
pause