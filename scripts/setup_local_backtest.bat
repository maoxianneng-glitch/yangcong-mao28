@echo off
chcp 65001 >nul
setlocal

echo ========================================
echo  yangcong 本地回测环境初始化
echo ========================================
echo.

cd /d "%~dp0.."
echo 工作目录: %CD%
echo.

if not exist ".venv\Scripts\python.exe" (
    echo [1/4] 创建虚拟环境...
    python -m venv .venv
    if errorlevel 1 (
        echo 失败: 未找到 python，请先安装 Python 3.12+
        exit /b 1
    )
) else (
    echo [1/4] 虚拟环境已存在，跳过
)

echo [2/4] 安装依赖...
call .venv\Scripts\activate.bat
python -m pip install -U pip
pip install -r requirements.txt
if errorlevel 1 exit /b 1

if not exist ".env" (
    echo [3/4] 从模板创建 .env（不含实盘密钥）...
    copy /Y .env.example .env >nul
    echo       已创建 .env，请确认 PAPER_TRADING_ENABLED=true
) else (
    echo [3/4] .env 已存在，跳过（请勿从服务器复制实盘 .env）
)

if not exist "data" mkdir data

echo [4/4] 检查回测脚本...
if exist "scripts\fetch_klines_1m.py" (
    echo       scripts\fetch_klines_1m.py         OK
)
if exist "scripts\replay_red_volume_gate.py" (
    echo       scripts\replay_red_volume_gate.py    OK
)
if exist "scripts\joint_replay_entry_exit.py" (
    echo       scripts\joint_replay_entry_exit.py   OK
)

echo.
echo ========================================
echo  初始化完成
echo ========================================
echo.
echo 下一步:
echo   1. 拉 K 线:  .venv\Scripts\python scripts\fetch_klines_1m.py
echo   2. 跑回测:  .venv\Scripts\python scripts\replay_red_volume_gate.py
echo   3. 同步数据: scripts\sync_data_from_server.bat
echo.
pause
