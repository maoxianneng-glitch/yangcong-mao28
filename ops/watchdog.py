"""
洋葱狙击系统 — 自治运维守护进程
独立于 Cursor 运行，巡检间隔由环境变量 WATCHDOG_INTERVAL_MIN（分钟）控制，通过 Telegram 推送报告

用法:
  python3 watchdog.py           # 前台运行
  nohup python3 watchdog.py &   # 后台运行

停止:
  kill $(cat /tmp/yc_watchdog.pid)
"""
from __future__ import annotations
import os
import re
import sys
import time
import json
import signal
import socket
import subprocess
from pathlib import Path
from datetime import datetime, timedelta
from collections import Counter

try:
    import requests
except ImportError:
    print("需要安装 requests: pip install requests")
    sys.exit(1)

from dotenv import load_dotenv

PROJECT_DIR = Path(__file__).resolve().parent.parent
LOG_FILE = PROJECT_DIR / "yangcong.log"
PID_FILE = Path("/tmp/yc_watchdog.pid")
# 与 ./yc restart 共用的"正在重启"文件锁；存在则 watchdog 跳过本轮重启
RESTART_LOCK = Path("/tmp/yc_restart.lock")
# yc 脚本路径（统一通过它做生命周期管理）
YC_SCRIPT = PROJECT_DIR / "yc"

load_dotenv(str(PROJECT_DIR / ".env"))
TG_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
TG_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "")

MAX_REPORT_LEN = 4000
RESTART_COOLDOWN_SEC = 120      # 自动重启冷却：一次重启后至少等 2 分钟
RESTART_MAX_PER_HOUR = 6        # 1 小时内最多自动重启 6 次（防无限重启风暴）
WEB_ENSURE_COOLDOWN_SEC = 60    # 观测台补拉冷却；只跑 ./yc web，禁止借道 restart
WATCHDOG_START_GRACE_SEC = 30   # 刚拉起 watchdog 时禁止误判主进程死亡去 yc restart
WEB_ENSURE_POLL_SEC = 30        # 巡检睡眠期间探观测台端口的间隔（现网 INTERVAL 可能是 60 分钟）

# 计划重启（防内存累积）：
#   - 运行时长 ≥ AUTO_RESTART_DAYS 天且本地无持仓 → 触发 ./yc restart
#   - 任何运行时长都禁止带仓计划重启
#   - AUTO_RESTART_DAYS 置 0 = 关闭计划重启
AUTO_RESTART_DAYS = int(os.getenv("WATCHDOG_AUTO_RESTART_DAYS", "7"))

try:
    _interval_raw = os.getenv("WATCHDOG_INTERVAL_MIN", "5").strip() or "5"
    _interval_parsed = int(_interval_raw)
except ValueError:
    _interval_parsed = 5
INTERVAL_MIN = max(1, _interval_parsed)  # 巡检周期间隔（分钟），至少 1

# 主进程健康且无异常时，仍定期推完整 TG 报告：目标约每 60 分钟一次（按 INTERVAL_MIN 折算轮数）。
# 旧逻辑固定每 6 轮推一次 → INTERVAL_MIN=60 时会变成约 6 小时才推，易被误认为「坏了」。
_TG_HEARTBEAT_ROUNDS = max(1, int(round(60 / INTERVAL_MIN)))


def tg_send(text: str) -> bool:
    if not TG_TOKEN or not TG_CHAT_ID:
        print(f"[TG 未配置] {text[:200]}")
        return False
    url = f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage"
    body = text[:MAX_REPORT_LEN]
    for mode in ("Markdown", None):
        try:
            payload = {"chat_id": TG_CHAT_ID, "text": body}
            if mode:
                payload["parse_mode"] = mode
            resp = requests.post(url, json=payload, timeout=10)
            if resp.ok:
                return True
            if mode == "Markdown":
                continue
            print(f"[TG 发送失败] status={resp.status_code} body={resp.text[:200]}")
            return False
        except Exception as e:
            print(f"[TG 发送异常] {e}")
            if mode == "Markdown":
                continue
            return False
    return False


def process_check_failed(proc: dict | None) -> bool:
    """ps 自己挂了 ≠ 主进程死了。查不清时禁止当死亡处理。"""
    return bool(isinstance(proc, dict) and proc.get("check_failed"))


def process_is_alive(proc: dict | None) -> bool:
    return bool(isinstance(proc, dict) and proc.get("running") and not proc.get("check_failed"))


def check_process() -> dict:
    try:
        # 用 ps 过滤真实 python 解释器，避免 tmux 命令行里带 main.py 被误判成主进程。
        result = subprocess.run(
            ["ps", "-eo", "pid=,etime=,rss=,comm=,args="],
            capture_output=True, text=True, timeout=5
        )
        if result.returncode != 0:
            err = (result.stderr or result.stdout or "").strip()[:200]
            return {
                "running": False,
                "check_failed": True,
                "error": f"ps rc={result.returncode} {err}".strip(),
            }
        candidates: list[dict] = []
        for line in result.stdout.splitlines():
            parts = line.strip().split(None, 4)
            if len(parts) < 5:
                continue
            pid, uptime, rss_kb, comm, cmdline = parts
            if not comm.startswith("python"):
                continue
            if "watchdog.py" in cmdline or "/ops/" in cmdline:
                continue
            if not (cmdline.rstrip().endswith("main.py")
                    or " main.py" in cmdline
                    or "main.py " in cmdline):
                continue
            try:
                candidates.append({
                    "pid": pid,
                    "uptime": uptime,
                    "mem_mb": int(rss_kb) / 1024,
                })
            except ValueError:
                continue

        if candidates:
            # 理论上只有 1 个；若异常出现多个，优先内存占用更高的真实主进程。
            chosen = max(candidates, key=lambda item: item["mem_mb"])
            return {"running": True, "check_failed": False, **chosen}
        return {"running": False, "check_failed": False}
    except Exception as exc:
        return {"running": False, "check_failed": True, "error": str(exc)[:200]}


def _safe_float(value, default: float = 0.0) -> float:
    try:
        if value is None or value == "":
            return default
        return float(value)
    except (TypeError, ValueError):
        return default


def _normalize_exchange_symbol(symbol: str) -> str:
    if not symbol:
        return symbol
    if symbol.endswith("USDT"):
        base = symbol[:-4]
        return f"{base}/USDT:USDT"
    return symbol


def _short_symbol(symbol: str) -> str:
    if not symbol:
        return "?"
    if "/USDT:USDT" in symbol:
        return symbol.split("/USDT:USDT", 1)[0]
    if symbol.endswith("USDT"):
        return symbol[:-4]
    return symbol


def _load_positions_map() -> dict[str, dict]:
    """兼容新旧 positions.json 结构，只返回真实持仓映射。"""
    out: dict[str, dict] = {}
    pos_file = PROJECT_DIR / "data" / "positions.json"
    if not pos_file.exists():
        return out
    try:
        raw = json.loads(pos_file.read_text(encoding="utf-8"))
    except Exception:
        return out
    if not isinstance(raw, dict) or not raw:
        return out
    positions = raw.get("positions")
    if isinstance(positions, dict):
        for sym, p in positions.items():
            out[sym] = p
    elif isinstance(raw, dict):
        # 兼容旧版扁平结构
        for sym, p in raw.items():
            if isinstance(p, dict):
                out[sym] = p
    return out


def analyze_recent_logs(minutes: int = 10) -> dict:
    if not LOG_FILE.exists():
        return {"errors": [], "warnings": [], "events": []}

    cutoff = datetime.now() - timedelta(minutes=minutes)
    cutoff_str = cutoff.strftime("%Y-%m-%d %H:%M")

    errors: list[str] = []
    warnings: list[str] = []
    events: list[str] = []
    error_types: Counter = Counter()

    try:
        with open(LOG_FILE, "r", encoding="utf-8", errors="replace") as f:
            f.seek(max(0, f.seek(0, 2) - 500_000))
            for line in f:
                if len(line) < 20:
                    continue
                ts_part = line[:16]
                if ts_part < cutoff_str:
                    continue

                if "| ERROR" in line or "| CRITICAL" in line:
                    errors.append(line.strip()[:200])
                    match = re.search(r"\| (ERROR|CRITICAL)\s+\| (\w+)\s+\| (.+)", line)
                    if match:
                        error_types[match.group(3)[:80]] += 1

                elif "| WARNING" in line:
                    if any(kw in line for kw in ["止损", "平仓", "失败", "熔断", "暂停", "异常"]):
                        warnings.append(line.strip()[:200])

                if any(kw in line for kw in ["左脚锚定", "右脚确认", "信号确认", "开仓", "平仓", "DCA", "熔断触发", "熔断解除"]):
                    events.append(line.strip()[:200])

    except Exception as e:
        errors.append(f"日志读取异常: {e}")

    return {
        "errors": errors[-20:],
        "warnings": warnings[-10:],
        "events": events[-10:],
        "error_types": error_types,
    }


def check_scan_freshness() -> dict:
    if not LOG_FILE.exists():
        return {"fresh": False, "last_scan": "未知"}

    try:
        with open(LOG_FILE, "r", encoding="utf-8", errors="replace") as f:
            f.seek(max(0, f.seek(0, 2) - 200_000))
            last_scan = ""
            watchlist = ""
            for line in f:
                if "Scanner 增量更新完成" in line or "冷启动完成" in line:
                    last_scan = line[:19]
                    watchlist = line.strip()

        if not last_scan:
            return {"fresh": False, "last_scan": "未找到扫描记录"}

        scan_time = datetime.strptime(last_scan, "%Y-%m-%d %H:%M:%S")
        age_min = (datetime.now() - scan_time).total_seconds() / 60
        return {
            "fresh": age_min < 15,
            "last_scan": last_scan,
            "age_min": age_min,
            "watchlist": watchlist[watchlist.find("监控列表"):] if "监控列表" in watchlist else "",
        }
    except Exception as e:
        return {"fresh": False, "last_scan": f"解析失败: {e}"}


def fetch_balance_and_positions() -> dict:
    """从交易所获取余额和持仓概况"""
    result = {"balance": None, "positions": []}
    try:
        import ccxt as ccxt_sync
        api_key = os.getenv("BINANCE_API_KEY", "")
        api_secret = os.getenv("BINANCE_API_SECRET", "")
        if not api_key or not api_secret:
            return result

        ex = ccxt_sync.binanceusdm({
            "apiKey": api_key,
            "secret": api_secret,
            "options": {"defaultType": "future"},
        })

        bal = ex.fetch_balance()
        usdt = bal.get("USDT", {})
        result["balance"] = {
            "free": float(usdt.get("free", 0)),
            "used": float(usdt.get("used", 0)),
            "total": float(usdt.get("total", 0)),
        }

        local_positions = _load_positions_map()
        raw_positions = bal.get("info", {}).get("positions", [])
        for p in raw_positions:
            amt = _safe_float(p.get("positionAmt", 0))
            if amt == 0:
                continue
            unrealized = _safe_float(p.get("unrealizedProfit", 0))
            sym = p.get("symbol", "?")
            local_sym = _normalize_exchange_symbol(sym)
            entry = _safe_float(p.get("entryPrice"))
            if entry <= 0:
                entry = _safe_float(local_positions.get(local_sym, {}).get("entry_price"))
            result["positions"].append({
                "symbol": local_sym or sym,
                "amount": amt,
                "entry": entry,
                "unrealized": unrealized,
            })
    except Exception as e:
        print(f"[余额查询失败] {e}")
    return result


def build_report(iteration: int, *, manual: bool = False) -> str:
    now = datetime.now().strftime("%Y-%m-%d %H:%M")

    proc = check_process()
    logs = analyze_recent_logs(INTERVAL_MIN)
    scan = check_scan_freshness()
    acct = fetch_balance_and_positions()

    if process_check_failed(proc):
        status_icon = "⚠️"
        err = str(proc.get("error") or "ps 异常")[:80]
        proc_line = f"⚠️ *进程检查失败，未判死亡，未重启* ({err})"
    elif process_is_alive(proc):
        status_icon = "✅"
        proc_line = (
            f"{status_icon} PID:{proc.get('pid','?')} "
            f"运行:{proc.get('uptime','?')} "
            f"内存:{proc.get('mem_mb', 0):.1f}MB"
        )
    else:
        status_icon = "❌"
        proc_line = "❌ *进程未运行！*"

    scan_icon = "✅" if scan.get("fresh") else "⚠️"
    scan_line = f"{scan_icon} 最近扫描: {scan['last_scan']}"
    if scan.get("age_min"):
        scan_line += f" ({scan['age_min']:.0f}分钟前)"
    if scan.get("watchlist"):
        scan_line += f"\n{scan['watchlist'][:100]}"

    err_count = len(logs["errors"])
    warn_count = len(logs["warnings"])
    evt_count = len(logs["events"])

    head = (
        f"🧅 *洋葱守护 手动巡检* | {now}"
        if manual
        else f"🧅 *洋葱守护 第{iteration}轮* | {now}"
    )
    lines = [
        head,
        "",
        f"*进程* {proc_line}",
        f"*扫描* {scan_line}",
        f"*近{INTERVAL_MIN}分钟* 错误:{err_count} 警告:{warn_count} 事件:{evt_count}",
    ]

    bal = acct.get("balance")
    if bal:
        lines.append("")
        lines.append(
            f"💰 *账户* 总额:{bal['total']:.2f}U "
            f"可用:{bal['free']:.2f}U 占用:{bal['used']:.2f}U"
        )

    ex_positions = acct.get("positions", [])
    if ex_positions:
        total_unrealized = sum(p["unrealized"] for p in ex_positions)
        u_style = "📈" if total_unrealized >= 0 else "📉"
        lines.append(
            f"{u_style} *持仓* {len(ex_positions)}个 "
            f"未实现:{total_unrealized:+.2f}U"
        )
        for p in ex_positions:
            sym = _short_symbol(p["symbol"])
            lines.append(
                f"  {sym} | 入场:{p['entry']:.6f} "
                f"| 浮盈:{p['unrealized']:+.2f}U"
            )
    elif bal:
        lines.append("📊 *持仓* 无")

    if logs["events"]:
        lines.append("")
        lines.append("*重要事件:*")
        for evt in logs["events"][-5:]:
            short = evt[20:] if len(evt) > 20 else evt
            lines.append(f"  {short[:100]}")

    if err_count > 0:
        lines.append("")
        lines.append(f"*错误({err_count}):*")
        for etype, count in logs["error_types"].most_common(5):
            lines.append(f"  ×{count} {etype[:80]}")

    if warn_count > 0 and err_count == 0:
        lines.append("")
        lines.append(f"*警告({warn_count}):*")
        for w in logs["warnings"][-3:]:
            short = w[20:] if len(w) > 20 else w
            lines.append(f"  {short[:100]}")

    if process_check_failed(proc):
        lines.append("")
        lines.append("⚠️ *进程存活未确认，跳过自动重启*")
    elif not process_is_alive(proc):
        lines.append("")
        lines.append("🚨 *系统已停止！请检查！*")

    if not scan.get("fresh") and process_is_alive(proc):
        lines.append("")
        lines.append("⚠️ *扫描超时，可能卡住*")

    if (
        err_count == 0
        and warn_count == 0
        and process_is_alive(proc)
        and scan.get("fresh")
    ):
        lines.append("")
        lines.append("💚 系统运行正常")

    return "\n".join(lines)


# 重启冷却 + 限频状态（模块级）
_last_restart_ts: float = 0.0
_restart_history: list[float] = []   # 最近一小时的 restart 时间戳
_last_web_ensure_ts: float = 0.0
_watchdog_started_ts: float = 0.0    # main() 里赋值；0 表示测试/未启动，grace 不生效


def dashboard_port() -> int:
    """观测台端口：读 DASHBOARD_PORT，缺省 8787。"""
    raw = (os.getenv("DASHBOARD_PORT") or "8787").strip().split("#", 1)[0].strip().split()[0]
    try:
        port = int(raw)
    except ValueError:
        return 8787
    if 1 <= port <= 65535:
        return port
    return 8787


def _port_listening(port: int) -> bool:
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=0.4):
            return True
    except OSError:
        return False


def ensure_web_ports() -> str | None:
    """观测台掉了只跑 ./yc web。禁止借道 ./yc restart。不再依赖 5173。"""
    port = dashboard_port()
    dash_up = _port_listening(port)
    if dash_up:
        return None
    if RESTART_LOCK.exists():
        return None
    now = time.time()
    global _last_web_ensure_ts
    if now - _last_web_ensure_ts < WEB_ENSURE_COOLDOWN_SEC:
        return None
    if not YC_SCRIPT.exists():
        msg = f"⚠️ 找不到 {YC_SCRIPT}，无法拉起观测台"
        tg_send(msg)
        return msg
    _last_web_ensure_ts = now
    try:
        result = subprocess.run(
            ["bash", str(YC_SCRIPT), "web"],
            cwd=str(PROJECT_DIR),
            capture_output=True,
            text=True,
            timeout=20,
        )
    except subprocess.TimeoutExpired:
        msg = "🚨 ./yc web 超时，观测台可能没拉起来"
        tg_send(msg)
        return msg
    except Exception as e:
        msg = f"🚨 ./yc web 异常: {e}"
        tg_send(msg)
        return msg
    dash2 = _port_listening(port)
    if result.returncode == 0 and dash2:
        msg = f"🔄 观测台 {port} 已拉起；主进程未动"
        tg_send(f"✅ {msg}")
        print(msg)
        return msg
    err = ((result.stderr or "") + "\n" + (result.stdout or "")).strip()[:300]
    msg = f"🚨 观测台 {port} 仍未听 rc={result.returncode} {err}"
    tg_send(msg)
    return msg


def _can_restart_now() -> tuple[bool, str]:
    """判断当前是否允许触发自动重启"""
    now = time.time()
    # ① 与手动 ./yc restart 互斥：见到锁文件就让位
    if RESTART_LOCK.exists():
        try:
            age = now - RESTART_LOCK.stat().st_mtime
            if age < 120:
                return False, f"手动重启进行中（锁年龄 {age:.0f}s），watchdog 让位"
            # 锁文件超过 2 分钟还在 → 视为残留，清掉
            RESTART_LOCK.unlink(missing_ok=True)
        except Exception:
            pass
    # ② 冷却期
    if now - _last_restart_ts < RESTART_COOLDOWN_SEC:
        wait = RESTART_COOLDOWN_SEC - (now - _last_restart_ts)
        return False, f"重启冷却中，剩 {wait:.0f}s"
    # ③ 1 小时内重启次数上限
    cutoff = now - 3600
    recent = [t for t in _restart_history if t >= cutoff]
    if len(recent) >= RESTART_MAX_PER_HOUR:
        return False, f"1 小时内已重启 {len(recent)} 次，超过上限 {RESTART_MAX_PER_HOUR}，停止自动重启"
    return True, ""


def auto_restart_process() -> str | None:
    """进程崩溃自动重启，返回重启信息或 None
    统一通过 ./yc restart 管理；带冷却 + 限频 + 与手动 restart 互斥。
    """
    proc = check_process()
    if process_check_failed(proc):
        err = str(proc.get("error") or "ps 异常")[:200]
        msg = f"⚠️ 进程检查失败，无法判断是否存活，跳过自动重启: {err}"
        tg_send(msg)
        print(f"[restart-skip] {msg}")
        return msg
    if process_is_alive(proc):
        return None
    if _watchdog_started_ts > 0 and (time.time() - _watchdog_started_ts) < WATCHDOG_START_GRACE_SEC:
        msg = f"⏸ 自动重启跳过: watchdog 刚启动（<{WATCHDOG_START_GRACE_SEC}s），避免误杀主进程"
        print(f"[restart-skip] {msg}")
        return msg

    ok, reason = _can_restart_now()
    if not ok:
        print(f"[restart-skip] {reason}")
        return f"⏸ 自动重启跳过: {reason}"

    if not YC_SCRIPT.exists():
        msg = f"🚨 找不到 {YC_SCRIPT}，无法自动重启"
        tg_send(msg)
        return msg

    tg_send("🚨 检测到洋葱主进程崩溃，正在通过 ./yc restart 自动重启...")
    global _last_restart_ts
    _last_restart_ts = time.time()
    _restart_history.append(_last_restart_ts)

    # 写入互斥锁（成功/失败都要清，给 finally 兜底）
    try:
        RESTART_LOCK.write_text(f"watchdog:{os.getpid()}:{int(time.time())}", encoding="utf-8")
    except Exception:
        pass

    try:
        # 必须脱离 watchdog 自己的 tmux 会话/进程组。
        # ./yc restart 会先 tmux kill-session yc-watchdog；若不 setsid，
        # 重启脚本会跟守护进程一起被杀掉，主进程永远拉不起来。
        result = subprocess.run(
            ["bash", str(YC_SCRIPT), "restart"],
            cwd=str(PROJECT_DIR),
            capture_output=True, text=True, timeout=30,
            env={**os.environ, "YC_RESTART_REASON": "watchdog_crash"},
            start_new_session=True,
        )
        if result.returncode != 0:
            msg = f"🚨 ./yc restart 失败: rc={result.returncode}\n{result.stderr[:300]}"
            tg_send(msg)
            return msg

        # 给 main.py 启动时间（rich live + 协程初始化大约 5-8s）
        time.sleep(8)
        proc2 = check_process()
        if process_check_failed(proc2):
            err = str(proc2.get("error") or "ps 异常")[:200]
            msg = f"⚠️ ./yc restart 已执行，但进程检查失败，请人工确认 main.py: {err}"
            tg_send(msg)
            return msg
        if process_is_alive(proc2):
            msg = f"🔄 进程已自动重启 PID:{proc2.get('pid')} 内存:{proc2.get('mem_mb',0):.0f}MB"
            tg_send(f"✅ {msg}")
            print(msg)
            return msg
        msg = "🚨 自动重启失败！./yc restart 执行了但没看到 main.py，需要人工干预"
        tg_send(msg)
        return msg
    except subprocess.TimeoutExpired:
        msg = "🚨 ./yc restart 超时（>30s），需要人工干预"
        tg_send(msg)
        return msg
    except Exception as e:
        msg = f"🚨 自动重启异常: {e}"
        tg_send(msg)
        return msg
    finally:
        RESTART_LOCK.unlink(missing_ok=True)


def _parse_etime(etime: str) -> int:
    """ps etime 格式 [[DD-]hh:]mm:ss → 秒"""
    if not etime:
        return 0
    days = 0
    rest = etime
    if "-" in rest:
        d_str, rest = rest.split("-", 1)
        try:
            days = int(d_str)
        except ValueError:
            return 0
    parts = rest.split(":")
    try:
        nums = [int(x) for x in parts]
    except ValueError:
        return 0
    while len(nums) < 3:
        nums.insert(0, 0)
    h, m, s = nums[-3:]
    return days * 86400 + h * 3600 + m * 60 + s


def auto_restart_for_uptime() -> str | None:
    """按运行时长定时重启（防内存累积）

    策略：
      - 运行 ≥ AUTO_RESTART_DAYS 天 + 无持仓 → 触发 ./yc restart
      - 有持仓时无条件暂缓，不设强制重启上限
      - 复用 _can_restart_now() 的冷却 / 限频 / 手动锁
      - 暂缓状态只打印不返回，避免每小时刷屏 TG
    """
    if AUTO_RESTART_DAYS <= 0:
        return None
    proc = check_process()
    if process_check_failed(proc) or not process_is_alive(proc):
        return None
    uptime_s = _parse_etime(proc.get("uptime", ""))
    if uptime_s < AUTO_RESTART_DAYS * 86400:
        return None

    local_positions = _load_positions_map()
    days = uptime_s / 86400
    if local_positions:
        print(
            f"[uptime-restart] 暂缓: 已运行 {days:.1f}d (≥{AUTO_RESTART_DAYS}d) "
            f"但本地仍有 {len(local_positions)} 个持仓，只等无仓窗口，不强制重启"
        )
        return None

    # 本地账可能漏掉手动仓/孤儿仓。计划重启前必须再向交易所确认；查询失败即 fail-closed。
    account = fetch_balance_and_positions()
    if account.get("balance") is None:
        print(
            f"[uptime-restart] 暂缓: 已运行 {days:.1f}d，但交易所仓位查询失败，"
            "无法证明无仓"
        )
        return None
    exchange_positions = account.get("positions") or []
    if exchange_positions:
        print(
            f"[uptime-restart] 暂缓: 交易所仍有 {len(exchange_positions)} 个持仓，"
            "本地账虽空也禁止计划重启"
        )
        return None

    ok, reason = _can_restart_now()
    if not ok:
        print(f"[uptime-restart] 跳过: {reason}")
        return f"⏸ 计划重启跳过: {reason}"

    if not YC_SCRIPT.exists():
        msg = f"🚨 找不到 {YC_SCRIPT}，无法计划重启"
        tg_send(msg)
        return msg

    reason_str = f"运行 {days:.1f}d ≥ {AUTO_RESTART_DAYS}d，无持仓窗口，按计划重启"
    tg_send(f"🔄 *计划重启*\n{reason_str}\n通过 ./yc restart 执行...")

    global _last_restart_ts
    _last_restart_ts = time.time()
    _restart_history.append(_last_restart_ts)

    try:
        RESTART_LOCK.write_text(
            f"watchdog-uptime:{os.getpid()}:{int(time.time())}",
            encoding="utf-8",
        )
    except Exception:
        pass

    try:
        result = subprocess.run(
            ["bash", str(YC_SCRIPT), "restart"],
            cwd=str(PROJECT_DIR),
            capture_output=True, text=True, timeout=30,
            env={**os.environ, "YC_RESTART_REASON": "watchdog_uptime"},
            start_new_session=True,
        )
        if result.returncode != 0:
            msg = f"🚨 计划重启失败: rc={result.returncode}\n{result.stderr[:300]}"
            tg_send(msg)
            return msg

        time.sleep(8)
        proc2 = check_process()
        if process_check_failed(proc2):
            err = str(proc2.get("error") or "ps 异常")[:200]
            msg = f"⚠️ 计划重启已执行，但进程检查失败，请人工确认 main.py: {err}"
            tg_send(msg)
            return msg
        if process_is_alive(proc2):
            msg = (
                f"✅ 计划重启完成 PID:{proc2.get('pid')} "
                f"内存:{proc2.get('mem_mb', 0):.0f}MB ({reason_str})"
            )
            tg_send(msg)
            print(msg)
            return msg
        msg = "🚨 计划重启执行了但未看到 main.py，需要人工干预"
        tg_send(msg)
        return msg
    except subprocess.TimeoutExpired:
        msg = "🚨 计划重启超时（>30s），需要人工干预"
        tg_send(msg)
        return msg
    except Exception as e:
        msg = f"🚨 计划重启异常: {e}"
        tg_send(msg)
        return msg
    finally:
        RESTART_LOCK.unlink(missing_ok=True)


def rotate_log_if_needed(max_mb: int = 200) -> str | None:
    """
    日志大小监控（只告警，不动文件）。

    主进程使用 RotatingFileHandler 持有 yangcong.log 句柄并自动轮转
    （maxBytes=50MB, backupCount=5）。watchdog 此处若 rename / touch
    会让主进程继续写入旧 inode，导致 yangcong.log 长期为空。
    所以这里仅做"超阈值告警"，把轮转完全交还给主进程。
    """
    if not LOG_FILE.exists():
        return None

    size_mb = LOG_FILE.stat().st_size / (1024 * 1024)
    if size_mb < max_mb:
        return None
    return f"📦 日志体积偏大: {size_mb:.0f}MB（主进程会自动轮转，watchdog 不接管）"


def check_scanner_stale() -> str | None:
    """扫描器超过 15 分钟没更新 → 告警"""
    scan = check_scan_freshness()
    age = scan.get("age_min", 0)
    if age > 15 and process_is_alive(check_process()):
        return f"⚠️ Scanner 已 {age:.0f} 分钟无更新，可能卡住！"
    return None


def check_position_aging() -> str | None:
    """持仓老化检测：>24h 提醒，>48h L2 告警"""
    positions = _load_positions_map()
    if not positions:
        return None

    def _pretty(key: str) -> str:
        return key.replace('/USDT:USDT', '')

    now = time.time()
    alerts = []
    for sym, pos in positions.items():
        entry_ts = pos.get("opened_at", pos.get("entry_ts", 0))
        if entry_ts <= 0:
            continue
        hold_h = (now - entry_ts) / 3600
        label = _pretty(sym)
        if hold_h > 48:
            alerts.append(f"🚨 {label} 持仓 {hold_h:.0f}h (>48h L2)")
        elif hold_h > 24:
            alerts.append(f"⚠️ {label} 持仓 {hold_h:.0f}h (>24h)")

    if alerts:
        return "持仓老化:\n" + "\n".join(alerts)
    return None


def check_disk_space(min_gb: float = 1.0) -> str | None:
    """磁盘空间不足告警"""
    try:
        stat = os.statvfs(str(PROJECT_DIR))
        free_gb = (stat.f_bavail * stat.f_frsize) / (1024 ** 3)
        if free_gb < min_gb:
            return f"🚨 磁盘空间不足！剩余 {free_gb:.1f}GB"
        return None
    except Exception:
        return None


def check_stop_loss_integrity() -> str | None:
    """独立检查交易所止损单是否存在（不依赖 AI）
    如果有持仓但无对应止损单 → 紧急告警
    """
    positions = _load_positions_map()
    if not positions:
        return None

    missing_sl = []
    for sym, pos in positions.items():
        native_sl = pos.get("last_native_sl", 0)
        if native_sl <= 0:
            name = sym.replace("/USDT:USDT", "")
            missing_sl.append(name)

    if missing_sl:
        return f"🚨 以下持仓无原生止损: {', '.join(missing_sl)} — 请立即检查！"

    try:
        import ccxt as ccxt_sync
        api_key = os.getenv("BINANCE_API_KEY", "")
        api_secret = os.getenv("BINANCE_API_SECRET", "")
        if not api_key or not api_secret:
            return "⚠️ 止损完整性无法核验：缺少 Binance API key/secret"

        ex = ccxt_sync.binanceusdm({
            "apiKey": api_key,
            "secret": api_secret,
            "options": {
                "defaultType": "future",
                "warnOnFetchOpenOrdersWithoutSymbol": False,
            },
        })
        ex.load_markets()

        no_exchange_sl = []
        verify_failed = []
        for sym, pos in positions.items():
            try:
                open_orders = ex.fetch_open_orders(
                    sym, params={"conditional": True}
                )
                # Algo orders fetched with conditional=True are stop/TP orders;
                # CCXT may return type=None for them, so just check if any exist
                # with side=SELL (reduce-only stop for long positions)
                stop_orders = [o for o in open_orders
                               if o.get("side", "").lower() == "sell"
                               or o.get("info", {}).get("side") == "SELL"]
                if not stop_orders:
                    name = sym.replace("/USDT:USDT", "")
                    no_exchange_sl.append(name)
            except Exception:
                verify_failed.append(sym.replace("/USDT:USDT", ""))

        if no_exchange_sl:
            return (f"🚨🚨 交易所无止损单: {', '.join(no_exchange_sl)}\n"
                    f"本地记录有持仓但交易所无条件委托！请立即检查！")
        if verify_failed:
            return (
                f"⚠️ 止损完整性无法核验: {', '.join(verify_failed)} — "
                "交易所条件单查询失败，请检查 API/网络"
            )

    except ImportError:
        return "⚠️ 止损完整性无法核验：ccxt 未安装"
    except Exception as e:
        return f"⚠️ 止损完整性检查异常: {e}"

    return None


def save_patrol_metrics(iteration: int) -> None:
    """将 watchdog 每轮巡检指标写入 metrics.jsonl"""
    try:
        from patrol_report import append_metrics
        import subprocess
        result = subprocess.run(
            ["bash", str(PROJECT_DIR / "ops" / "monitor.sh"), "patrol"],
            capture_output=True, text=True, timeout=15
        )
        if result.returncode == 0:
            patrol_data = json.loads(result.stdout)
            append_metrics(iteration, patrol_data)
    except Exception:
        pass


_mem_history: list[float] = []

_dns_fail_streak: int = 0
_DNS_HOSTS = ("api.binance.com", "fapi.binance.com")


def check_dns_health() -> str | None:
    """DNS 解析健康检查

    main.py 一旦启动会建立 ws / https 长连接；DNS 配置坏掉时连接还能撑一段时间，
    但任何新建 REST 调用、平仓单、止损重挂都会失败。所以即使 main.py 看起来还活着，
    DNS 挂掉也是必须立刻告警的高危事件。

    策略：用 socket.getaddrinfo 测两个币安域名，连续两轮全部失败才告警（避免一次抖动刷屏）。
    """
    global _dns_fail_streak
    import socket
    failed: list[str] = []
    for host in _DNS_HOSTS:
        try:
            socket.getaddrinfo(host, 443, socket.AF_INET, socket.SOCK_STREAM)
        except Exception as e:
            failed.append(f"{host}: {e.__class__.__name__}")

    if not failed:
        if _dns_fail_streak >= 2:
            _dns_fail_streak = 0
            return f"✅ DNS 解析恢复 ({', '.join(_DNS_HOSTS)})"
        _dns_fail_streak = 0
        return None

    _dns_fail_streak += 1
    if _dns_fail_streak == 1:
        # 第一次失败：本地解析可能瞬时抖动，仅打印不告警
        print(f"[dns-check] 第 1 次失败: {' | '.join(failed)} (再失败一次才告警)")
        return None

    # 第 ≥2 次失败：升级告警
    msg = (
        f"🚨 DNS 解析连续 {_dns_fail_streak} 次失败！\n"
        + "\n".join(f"  - {f}" for f in failed)
        + "\n\nmain.py 长连接可能仍存活，但任何新 REST 调用 / 重挂止损 / 平仓都会失败。"
        + "\n请立即检查 /etc/resolv.conf 与网络。"
    )
    return msg


def check_memory_trend() -> str | None:
    """内存持续增长趋势检测"""
    proc = check_process()
    if process_check_failed(proc) or not process_is_alive(proc):
        return None

    mem = proc.get("mem_mb", 0)
    _mem_history.append(mem)
    if len(_mem_history) > 30:
        _mem_history.pop(0)

    if len(_mem_history) >= 12:
        first_avg = sum(_mem_history[:4]) / 4
        last_avg = sum(_mem_history[-4:]) / 4
        growth = last_avg - first_avg
        if growth > 50:
            return f"⚠️ 内存持续增长 {first_avg:.0f}→{last_avg:.0f}MB (+{growth:.0f}MB) 疑似泄漏"
    return None


def _acquire_singleton_lock() -> None:
    """单实例锁：检查 PID_FILE，已有活进程 → 直接 exit。"""
    if PID_FILE.exists():
        try:
            old_pid = int(PID_FILE.read_text().strip() or "0")
            if old_pid > 0:
                # 0 信号检测进程是否存活
                try:
                    os.kill(old_pid, 0)
                    print(f"⚠️ 已有 watchdog 在跑 (PID {old_pid})，本实例退出")
                    sys.exit(0)
                except OSError:
                    # 进程不存在 → 残留 PID 文件
                    print(f"清理残留 PID 文件 (旧 PID {old_pid} 已死)")
        except (ValueError, OSError):
            pass
    PID_FILE.write_text(str(os.getpid()), encoding="utf-8")


def main():
    _acquire_singleton_lock()

    def cleanup(sig, frame):
        PID_FILE.unlink(missing_ok=True)
        RESTART_LOCK.unlink(missing_ok=True)
        print("\n守护进程已停止")
        sys.exit(0)

    signal.signal(signal.SIGTERM, cleanup)
    signal.signal(signal.SIGINT, cleanup)

    global _watchdog_started_ts
    _watchdog_started_ts = time.time()

    if not TG_TOKEN or not TG_CHAT_ID:
        print("⚠️ 未配置 TELEGRAM_BOT_TOKEN/CHAT_ID，告警仅打印到 stdout")

    iteration = 0
    last_daily_date = ""
    print(f"🧅 洋葱守护进程启动 | 间隔: {INTERVAL_MIN}分钟 | PID: {os.getpid()}")
    print(f"   TG 定期报告: 约每 {_TG_HEARTBEAT_ROUNDS} 轮（≈{_TG_HEARTBEAT_ROUNDS * INTERVAL_MIN} 分钟）一次（无异常时）")
    auto_restart_desc = (
        f"{AUTO_RESTART_DAYS}d/仅无仓"
        if AUTO_RESTART_DAYS > 0 else "已关闭"
    )
    tg_send(
        f"🧅 *洋葱守护进程启动*\n"
        f"间隔: {INTERVAL_MIN}分钟\n"
        f"TG 定期报告: 约每 {_TG_HEARTBEAT_ROUNDS} 轮（≈{_TG_HEARTBEAT_ROUNDS * INTERVAL_MIN} 分钟）一次（无异常时）\n"
        f"PID: {os.getpid()}\n"
        f"冷却: {RESTART_COOLDOWN_SEC}s\n限频: {RESTART_MAX_PER_HOUR}/h\n"
        f"计划重启: {auto_restart_desc}"
    )

    while True:
        iteration += 1
        try:
            # ── 自动维护 ──
            actions: list[str] = []

            restart_msg = auto_restart_process()
            if restart_msg:
                actions.append(restart_msg)

            uptime_restart_msg = auto_restart_for_uptime()
            if uptime_restart_msg:
                actions.append(uptime_restart_msg)

            web_msg = ensure_web_ports()
            if web_msg:
                actions.append(web_msg)

            rotate_msg = rotate_log_if_needed()
            if rotate_msg:
                actions.append(rotate_msg)

            stale_msg = check_scanner_stale()
            if stale_msg:
                actions.append(stale_msg)

            aging_msg = check_position_aging()
            if aging_msg:
                actions.append(aging_msg)

            disk_msg = check_disk_space()
            if disk_msg:
                actions.append(disk_msg)

            mem_msg = check_memory_trend()
            if mem_msg:
                actions.append(mem_msg)

            dns_msg = check_dns_health()
            if dns_msg:
                actions.append(dns_msg)
                # DNS 故障 → 立即推 TG，不等到本轮整体推送
                if dns_msg.startswith("🚨"):
                    tg_send(dns_msg)

            if iteration % 3 == 0:
                sl_msg = check_stop_loss_integrity()
                if sl_msg:
                    actions.append(sl_msg)
                    tg_send(sl_msg)

            save_patrol_metrics(iteration)

            # ── 每日汇总（跨日时触发） ──
            today_str = datetime.now().strftime("%Y-%m-%d")
            if today_str != last_daily_date:
                try:
                    sys.path.insert(0, str(PROJECT_DIR))
                    from ops.patrol_report import generate_daily_summary, send_tg as pr_tg
                    path = generate_daily_summary()
                    summary_text = Path(path).read_text(encoding="utf-8")
                    tg_lines = summary_text.split("\n")[:15]
                    pr_tg("📊 *每日汇总*\n" + "\n".join(tg_lines))
                    print(f"[每日汇总] 已生成: {path}")
                except Exception as e:
                    print(f"[每日汇总] 生成失败: {e}")
                last_daily_date = today_str

            # ── 生成报告 ──
            report = build_report(iteration)
            if actions:
                report += "\n\n*自动维护:*\n" + "\n".join(f"  {a}" for a in actions)

            print(f"\n{'='*40}")
            print(report)
            print(f"{'='*40}")

            proc = check_process()
            logs = analyze_recent_logs(INTERVAL_MIN)
            has_issues = (
                process_check_failed(proc)
                or not process_is_alive(proc)
                or len(logs["errors"]) > 0
                or len(logs["events"]) > 0
                or len(actions) > 0
            )

            if has_issues or (iteration - 1) % _TG_HEARTBEAT_ROUNDS == 0:
                tg_send(report)
            else:
                nxt = _TG_HEARTBEAT_ROUNDS - ((iteration - 1) % _TG_HEARTBEAT_ROUNDS)
                print(
                    f"[{datetime.now():%H:%M}] 无异常，跳过TG推送 "
                    f"(约每{_TG_HEARTBEAT_ROUNDS}轮推送≈{_TG_HEARTBEAT_ROUNDS * INTERVAL_MIN}分钟；下轮完整报告还剩 {nxt} 轮)"
                )

        except Exception as e:
            print(f"巡检异常: {e}")
            tg_send(f"🚨 洋葱守护巡检异常: {e}")

        _sleep_between_patrols()


def _sleep_between_patrols() -> None:
    """现网 INTERVAL 可能是 60 分钟；睡眠期间仍探观测台端口，免得观测台死了要等一轮。"""
    remaining = max(1, INTERVAL_MIN) * 60
    while remaining > 0:
        chunk = min(WEB_ENSURE_POLL_SEC, remaining)
        time.sleep(chunk)
        remaining -= chunk
        if remaining <= 0:
            break
        try:
            msg = ensure_web_ports()
            if msg:
                print(f"[web-ensure] {msg}")
        except Exception as exc:
            print(f"[web-ensure] {exc}")


if __name__ == "__main__":
    main()
