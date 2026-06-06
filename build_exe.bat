@echo off
cd /d "%~dp0"
echo Installing PyInstaller if needed...
pip install pyinstaller>=6.0 --quiet
echo Building StreamTranslate.exe ...
pyinstaller --noconfirm streamtranslate.spec
if errorlevel 1 (
  echo Build failed.
  exit /b 1
)
echo.
echo Done. Executable: dist\StreamTranslate.exe
echo First run creates config.json with default keys beside the exe — fill API keys and restart.
pause
