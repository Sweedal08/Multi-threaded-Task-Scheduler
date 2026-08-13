@echo off
setlocal
if not exist out mkdir out
dir /s /b src\*.java > files.txt
javac -encoding UTF-8 -d out @files.txt 2> build-errors.txt
if %errorlevel% neq 0 (
    echo BUILD FAILED
    type build-errors.txt
    del build-errors.txt 2>nul
    exit /b 1
)
del build-errors.txt 2>nul
echo BUILD OK
endlocal