@echo off
setlocal
cd /d "%~dp0"

if /i "%~1"=="--run" goto run_crawler

set "RUN_DIR=%TEMP%\crawler-%RANDOM%-%RANDOM%"
mkdir "%RUN_DIR%" || exit /b 1

rem Group 1 - 1051 workers total
call :start_crawler 1
call :start_crawler 400
call :start_crawler 125
call :start_crawler 250
call :start_crawler 275
call :wait_for_batch 1 400 125 250 275

rem Group 2 - 1050 workers total
call :start_crawler 25
call :start_crawler 425
call :start_crawler 225
call :start_crawler 375
call :wait_for_batch 25 425 225 375

rem Group 3 - 1050 workers total
call :start_crawler 50
call :start_crawler 450
call :start_crawler 200
call :start_crawler 350
call :wait_for_batch 50 450 200 350

rem Group 4 - 1050 workers total
call :start_crawler 75
call :start_crawler 475
call :start_crawler 175
call :start_crawler 325
call :wait_for_batch 75 475 175 325

rem Group 5 - 1050 workers total
call :start_crawler 100
call :start_crawler 500
call :start_crawler 150
call :start_crawler 300
call :wait_for_batch 100 500 150 300

del /q "%RUN_DIR%\*.done"
rmdir "%RUN_DIR%"
echo All crawler runs completed.
exit /b

:start_crawler
start "Crawler - %~1 workers" "%ComSpec%" /d /k ""%~f0" --run %~1 "%RUN_DIR%""
exit /b

:wait_for_batch
echo Waiting for workers: %*
:wait_again
for %%W in (%*) do (
    if not exist "%RUN_DIR%\%%W.done" (
        timeout /t 1 /nobreak >nul
        goto wait_again
    )
)
exit /b

:run_crawler
..\.venv\Scripts\python.exe src\main.py --workers %~2
> "%~3\%~2.done" echo done
exit /b
