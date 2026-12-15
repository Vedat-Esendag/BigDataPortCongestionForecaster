@echo off
setlocal
set "root=%~dp0..\services"
set "VISITS_SOURCE=cassandra"
if not defined KUBECONFIG set "KUBECONFIG=%~dp0..\infra\k8s\cluster\kubeconfig.yaml"
if not defined HARBOUR_DB set "HARBOUR_DB=%~dp0..\data\esbjerg.sqlite3"
if not exist "%KUBECONFIG%" (
  echo Set KUBECONFIG to the team configuration file and connect the university VPN.
  pause
  exit /b 1
)
curl.exe -fsS http://127.0.0.1:8000/health >nul 2>nul || start "Esbjerg live API" /D "%root%\api" "%root%\api\.venv\Scripts\python.exe" -m uvicorn api.school:app --host 127.0.0.1 --port 8000
curl.exe -fsS http://127.0.0.1:5173/ >nul 2>nul || start "Harbour planner" /D "%root%\dashboard" node.exe node_modules/vite/bin/vite.js --host 127.0.0.1 --strictPort
for /L %%i in (1,1,25) do (
  curl.exe -fsS --max-time 2 http://127.0.0.1:5173/api/ports 2>nul | findstr /R /C:"school..true" >nul && goto ready
  timeout /t 1 /nobreak >nul
)
echo Cannot reach the live planner. Check ports 8000 and 5173 and connect the university VPN.
pause
exit /b 1
:ready
start "" http://127.0.0.1:5173/
