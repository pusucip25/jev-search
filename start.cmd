@echo off
REM Starts Jev Search on http://127.0.0.1:3000
REM Requires TYPESAFE_API_KEY in the environment, or in %USERPROFILE%\.typesafe\key
REM Optional: set BRAVE_API_KEY=... (otherwise the free, keyless Keenable provider is used)
cd /d "%~dp0"

if not defined TYPESAFE_API_KEY if exist "%USERPROFILE%\.typesafe\key" (
  set /p TYPESAFE_API_KEY=<"%USERPROFILE%\.typesafe\key"
)
if not defined TYPESAFE_API_KEY (
  echo Missing TYPESAFE_API_KEY. Set it in the environment or put it in %%USERPROFILE%%\.typesafe\key
  pause
  exit /b 1
)

echo Starting on http://127.0.0.1:3000 ...
start "" http://127.0.0.1:3000
target\release\jev-search.exe
pause
