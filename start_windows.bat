@echo off
setlocal
cd /d "%~dp0"

echo ============================================================
echo    Anomalyze - Real-Time Log Anomaly Detection (Windows)
echo ============================================================

if /I "%~1"=="train" (
    echo [Train Mode] Training LogBERT model and seeding Drain3 templates...
    python "%~dp0python\logbert_model.py"
    exit /b %ERRORLEVEL%
)

if /I "%~1"=="cluster" (
    powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0start_windows.ps1" -Mode cluster
    exit /b %ERRORLEVEL%
)

if not exist "%~dp0python\models\logbert.pt" (
    echo [Setup] Training initial LogBERT model and seeding Drain3 templates...
    python "%~dp0python\logbert_model.py"
)

if "%PORT%"=="" set PORT=3000
echo [Windows Native Mode] Launching Anomalyze Pipeline and Dashboard at http://localhost:%PORT% ...
python "%~dp0python\windows_server.py"
