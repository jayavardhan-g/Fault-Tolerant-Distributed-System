@echo off
REM Windows build for plain Command Prompt / PowerShell.
REM Needs g++ from MSYS2 or MinGW-w64 on your PATH.
REM (If you use Git Bash, run ./build.sh instead - it does the same thing.)

setlocal
cd /d "%~dp0"

if "%CXX%"=="" set CXX=g++

echo compiling with %CXX% ...
%CXX% -std=c++20 -O2 -pthread -Wall -Wextra -Wno-unused-parameter ^
  -static-libgcc -static-libstdc++ -Iinclude ^
  src\main.cpp src\raft_node.cpp src\storage.cpp src\transport.cpp ^
  src\state_machine.cpp src\telemetry.cpp src\fault.cpp ^
  -o raftkv.exe -lws2_32

if errorlevel 1 (
  echo build failed
  exit /b 1
)

echo done -^> raftkv.exe
