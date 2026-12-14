# 洋葱策略研究与观测台 · mao28

这是一个面向加密衍生品的 Python 研究项目，包含行情采集、策略信号与影子盘记录、订单状态跟踪，以及用于查看运行状态和研究数据的 React 观测台。

## 目录

- `core/`：策略、数据质量、状态与风控逻辑
- `services/`：行情研究、消息机器人和观测台 API
- `web/`：React 观测台和前端测试
- `scripts/`：研究与回放脚本
- `tests/`：后端测试

## 本地开发

后端使用 Python 3.11 或兼容版本，前端使用 Node.js 22.12+ 或 24。

```sh
python -m venv .venv
# 激活虚拟环境后
python -m pip install -r requirements.txt
python -m unittest discover -s tests

cd web
npm ci
npm test
npm run build
```

项目根目录下的 `.env.example` 列出了环境变量。需要运行后端时，将它复制为 `.env`，使用你自己的 Binance 测试网凭据，并保留 `USE_TESTNET=true` 和 `PAPER_TRADING_ENABLED=true`。从根目录运行 `python main.py`。观测台默认使用 `127.0.0.1:8787`，请保留回环地址绑定。`.env` 和 `data/` 中的运行数据应留在本机。

本项目包含交易执行路径。请先在测试网和模拟环境中检查行为。

## 反馈

欢迎通过 GitHub Issues 报告问题。请贴最小复现和已脱敏的日志。
