@echo off
setlocal
pushd "%~dp0" || exit /b 1

if not exist ".venv\Scripts\python.exe" (
    where py >nul 2>&1
    if errorlevel 1 (
        python -m venv .venv
    ) else (
        py -3 -m venv .venv
    )
    if errorlevel 1 goto failed
)

".venv\Scripts\python.exe" -m pip --disable-pip-version-check install -r requirements.txt
if errorlevel 1 goto failed

if not defined FIREGAME_HOST set "FIREGAME_HOST=0.0.0.0"
if not defined FIREGAME_PORT set "FIREGAME_PORT=8765"
".venv\Scripts\python.exe" -m uvicorn server:app --host "%FIREGAME_HOST%" --port "%FIREGAME_PORT%" --ws-max-size 262144 --workers 1
if errorlevel 1 goto failed
popd
exit /b 0

:failed
echo FireGame Server could not start. Check the output above and Python 3.10+.
popd
if /i "%~1"=="--no-pause" exit /b 1
pause
exit /b 1
