@echo off
cd /d "%~dp0"
powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%~dp0run.ps1"
if errorlevel 1 (
 echo Run failed. Please keep this window open.
) else (
 echo Finished. Results are in the results folder.
 explorer.exe "%~dp0results"
)
pause
