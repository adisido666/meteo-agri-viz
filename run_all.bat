@echo off
chcp 65001 >nul
REM ============================================================
REM  农业气候区划与作物适宜播期推算系统 · Windows 一键运行脚本
REM ============================================================
setlocal

cd /d "%~dp0"

REM ---- 按实际 JDK 路径修改 ----
if "%JAVA_HOME%"=="" set "JAVA_HOME=D:\jkd8"
set "SPARK_LOCAL_IP=127.0.0.1"

REM ---- 必须用项目虚拟环境的解释器，裸 python 会指向系统环境 ----
set "PY=%USERPROFILE%\.workbuddy\binaries\python\envs\agri312\Scripts\python.exe"
if not exist "%PY%" (
    echo [错误] 找不到虚拟环境: %PY%
    echo        请修改本脚本中的 PY 变量。
    pause
    exit /b 1
)

echo ============================================================
echo   JAVA_HOME = %JAVA_HOME%
echo ============================================================
"%JAVA_HOME%\bin\java" -version 2>&1 | findstr /i version

if "%1"=="etl"      goto :etl
if "%1"=="pipeline" goto :pipeline
if "%1"=="serve"    goto :serve
if "%1"=="all"      goto :all

:menu
echo.
echo  用法: run_all.bat [download ^| etl ^| pipeline ^| serve ^| all]
echo.
echo    download   采集真实农业气象数据（NASA POWER）
echo    etl        运行 Spark ETL 清洗
echo    pipeline   运行全部分析作业 job1 - job6
echo    serve      启动 Web 服务并打开大屏
echo    all        依次执行 download -^> etl -^> pipeline -^> serve
echo.
goto :eof

:download
echo [1/1] 采集数据 ...
"%PY%" scripts\01_download.py
goto :eof

:etl
echo [1/1] Spark ETL 清洗 ...
"%PY%" scripts\02_etl.py
goto :eof

:pipeline
echo [1/1] 运行分析流水线 ...
"%PY%" scripts\03_run_pipeline.py --skip-etl
goto :eof

:serve
echo [1/1] 启动服务 http://127.0.0.1:8000 ...
"%PY%" -m uvicorn backend.app:app --host 127.0.0.1 --port 8000
goto :eof

:all
echo [1/4] 采集真实农业气象数据 ...
"%PY%" scripts\01_download.py || goto :err
echo.
echo [2/4] Spark ETL 清洗 ...
"%PY%" scripts\02_etl.py || goto :err
echo.
echo [3/4] 运行分析流水线 ...
"%PY%" scripts\03_run_pipeline.py --skip-etl || goto :err
echo.
echo [4/4] 启动服务 http://127.0.0.1:8000 ...
"%PY%" -m uvicorn backend.app:app --host 127.0.0.1 --port 8000
goto :eof

:err
echo.
echo 执行失败，请检查上面的错误信息。
exit /b 1
