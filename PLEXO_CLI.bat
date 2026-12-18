@echo off
setlocal
set "MOD_ROOT=%~dp0"
if "%MOD_ROOT:~-1%"=="\" set "MOD_ROOT=%MOD_ROOT:~0,-1%"
node "%MOD_ROOT%\out-headless\headless\cli.js" %*
exit /b %ERRORLEVEL%
