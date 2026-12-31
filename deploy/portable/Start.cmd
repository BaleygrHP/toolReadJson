@echo off
setlocal EnableExtensions DisableDelayedExpansion
title toolReadJson Web
pushd "%~dp0" || goto folder_error
echo Starting toolReadJson Web. Please keep this window open.
echo The browser will open when ready. Press Ctrl+C to stop.
echo Local address: http://127.0.0.1:8000/
for %%F in (runtime\python.exe start_portable.py app_web.py webui\index.html) do (
    if not exist "%%F" (
        echo Missing %%F. Extract the entire ZIP before running Start.cmd.
        goto failed
    )
)
if not exist config.json echo Warning: missing config.json - see README.md
if not exist ofc_cd\ echo Warning: missing ofc_cd - see README.md
"runtime\python.exe" -B -u start_portable.py 2>startup.log
if "%errorlevel%"=="0" goto done
echo Startup failed. Check startup.log in this folder.
if exist startup.log type startup.log
:failed
popd
pause
exit /b 1
:folder_error
echo Cannot access the application folder. Extract the ZIP to a writable folder first.
pause
exit /b 1
:done
popd
exit /b 0
