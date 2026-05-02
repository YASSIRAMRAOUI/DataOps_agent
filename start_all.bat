@echo off
timeout /t 15
start "Pipeline" start_pipeline.bat
timeout /t 5
start "Agent" start_agent.bat