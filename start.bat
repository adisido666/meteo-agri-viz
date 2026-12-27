@echo off
chcp 65001 >nul
setlocal

REM ============================================================
REM  一键打开系统：启动 Web 服务 + 自动打开浏览器
REM  直接双击本文件即可，不需要任何配置
REM ============================================================

cd /d "%~dp0"

REM 用 USERPROFILE 变量定位虚拟环境，避免中文用户名写死进脚本导致编码问题
set "PY=%USERPROFILE%\.workbuddy\binaries\python\envs\agri312\Scripts\python.exe"

if not exist "%PY%" (
    echo.
    echo   [错误] 找不到项目所需的虚拟环境：
    echo          %PY%
    echo.
    echo   请改用 PyCharm 打开项目，并手动把解释器指到上面这个路径。
    echo.
    pause
    exit /b 1
)

echo ============================================================
echo    基于 Spark 的农业气候区划与作物适宜播期推算系统
echo    地址：http://127.0.0.1:8000
echo ============================================================
echo.
echo    正在启动服务，约 3 秒后浏览器会自动打开……
echo    本窗口不要关，关闭窗口即停止服务。
echo.

REM 延迟约 3 秒后自动打开浏览器（给服务一点启动时间）
REM 用 ping 而非 timeout 做延时：timeout 在无控制台环境下会报错
start "" /min cmd /c "ping -n 4 127.0.0.1 >nul & start http://127.0.0.1:8000"

"%PY%" -m uvicorn backend.app:app --host 127.0.0.1 --port 8000

echo.
echo    服务已停止。
pause
