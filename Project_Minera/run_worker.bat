@echo off
setlocal EnableExtensions EnableDelayedExpansion

REM =========================================================
REM CONFIGURATION
REM =========================================================

set "LOG_DIR=F:\Python_Code\Project_Minera\streamlit_run_logs"
set "PYTHON_EXE=C:\Program Files\Python313\python.exe"
set "PYTHON_SCRIPT=F:\Python_Code\Project_Minera\contract_worker.py"
set "PYTHONPATH=F:\Python_Code\Project_Minera"
set "PROJECT_ROOT=F:\Python_Code\Project_Minera"

cd /d "%PROJECT_ROOT%"

REM Number of minutes without logs before running Python
set "THRESHOLD_MINUTES=15"

REM =========================================================
REM FIND LATEST LOG FILE
REM =========================================================
:LOOP

set "LATEST_LOG="
set "MINUTES_OLD="

for /f "delims=" %%F in ('dir /b /a-d /o-d "%LOG_DIR%\*.log" 2^>nul') do (
    set "LATEST_LOG=%LOG_DIR%\%%F"
    goto :FOUND_LOG
)

echo [%date% %time%] No log files found in %LOG_DIR%.
goto :RUN_PYTHON

:FOUND_LOG

echo [%date% %time%] Latest log: "%LATEST_LOG%" >> "F:\Python_Code\Project_Minera\run_worker.log"

REM =========================================================
REM CHECK LAST WRITE TIME
REM =========================================================

for /f %%M in ('powershell -NoProfile -Command "$f=Get-Item -LiteralPath '%LATEST_LOG%'; [math]::Floor(((Get-Date)-$f.LastWriteTime).TotalMinutes)"') do (
    set "MINUTES_OLD=%%M"
)

echo [%date% %time%] Latest log was updated !MINUTES_OLD! minute(s) ago. >> "F:\Python_Code\Project_Minera\run_worker.log"

REM =========================================================
REM DECISION
REM =========================================================

if !MINUTES_OLD! GEQ %THRESHOLD_MINUTES% (
    echo [%date% %time%] No log activity for at least %THRESHOLD_MINUTES% minutes. >> "F:\Python_Code\Project_Minera\run_worker.log"
    goto :RUN_PYTHON
) else (
    echo [%date% %time%] Logs are active. Nothing to do. >> "F:\Python_Code\Project_Minera\run_worker.log"
    goto :END
)

REM =========================================================
REM RUN PYTHON SCRIPT
REM =========================================================

:RUN_PYTHON

REM Clear any stale streamlit STOP request
if exist "F:\Python_Code\Project_Minera\contract_workspace\data\cancel_prod.flag" (
	echo [%date% %time%] cancel_prod.flag found. >> "F:\Python_Code\Project_Minera\run_worker.log"
	del /q "F:\Python_Code\Project_Minera\contract_workspace\data\cancel_prod.flag"
	echo [%date% %time%] Previous Stop Request cleared. >> "F:\Python_Code\Project_Minera\run_worker.log"
)else (
	echo [%date% %time%] cancel_prod.flag not found >> "F:\Python_Code\Project_Minera\run_worker.log"
)

echo [%date% %time%] starting Prod worker... >> "F:\Python_Code\Project_Minera\run_worker.log"

start "" /b "%PYTHON_EXE%" "%PYTHON_SCRIPT%" --mode PROD --ariba-user 914222 --all-contracts
goto :END

:END
powershell -NoProfile -Command "start-sleep -seconds 60"
goto LOOP