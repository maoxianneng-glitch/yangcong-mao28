"""
巡检报告持久化 + 结构化指标追踪 + 跨会话状态管理 + 跨模型任务交接
供 AI 巡检流程和 watchdog 调用

用法:
  python3 patrol_report.py save --round 50 --summary "系统正常" --issues "BEAT未盈利,NOM持仓长" --model "Opus4.6"
  python3 patrol_report.py state                # 查看跨会话巡检状态
  python3 patrol_report.py recent [N]           # 最近 N 份报告
  python3 patrol_report.py trade-stats [days]   # 交易统计（含 DCA 分析 + 滑点追踪）
  python3 patrol_report.py metrics              # 今日指标
  python3 patrol_report.py daily                # 生成每日摘要
  python3 patrol_report.py anomalies [hours]    # 异常趋势检测
  python3 patrol_report.py tasks                # 查看待处理任务
  python3 patrol_report.py add-task "描述"       # 添加任务
  python3 patrol_report.py resolve-task N       # 标记第N个任务已处理
"""
from __future__ import annotations
import json
import os
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime
from pathlib import Path

PROJECT_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_DIR / "data"
PATROL_DIR = DATA_DIR / "patrol"
DAILY_DIR = PATROL_DIR / "daily"
METRICS_FILE = DATA_DIR / "metrics.jsonl"
TRADES_FILE = DATA_DIR / "trades.jsonl"
STATE_FILE = DATA_DIR / "patrol_state.json"
TASKS_FILE = DATA_DIR / "pending_tasks.json"

PATROL_DIR.mkdir(parents=True, exist_ok=True)
DAILY_DIR.mkdir(parents=True, exist_ok=True)

ENV_FILE = PROJECT_DIR / ".env"


def _load_tg_config() -> tuple[str, str]:
    """从 .env 读取 TG 配置"""
    token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    chat = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    if not token or not chat:
        try:
            text = ENV_FILE.read_text(encoding="utf-8")
            import re
            m = re.search(r"^TELEGRAM_BOT_TOKEN\s*=\s*(.+)$", text, re.MULTILINE)
            if m:
                token = m.group(1).strip()
            m = re.search(r"^TELEGRAM_CHAT_ID\s*=\s*(.+)$", text, re.MULTILINE)
            if m:
                chat = m.group(1).strip()
        except OSError:
            pass
    return token, chat


def send_tg(text: str) -> bool:
    """发送 Telegram 消息"""
    token, chat = _load_tg_config()
    if not token or not chat:
        return False
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    body = json.dumps(
        {"chat_id": chat, "text": text, "parse_mode": "Markdown"},
        ensure_ascii=False,
    ).encode("utf-8")
    try:
        req = urllib.request.Request(
            url, data=body, headers={"Content-Type": "application/json"}, method="POST"
        )
        with urllib.request.urlopen(req, timeout=10) as resp:
            resp.read()
        return True
    except (urllib.error.URLError, TimeoutError, OSError):
        return False


def send_patrol_tg(round_num: int, patrol_json: dict, summary: str) -> bool:
    """发送巡检摘要到 Telegram"""
    proc = patrol_json.get("process", {})
    positions = patrol_json.get("positions", {})
    errors = patrol_json.get("errors", {})

    status = "✅" if proc.get("running") and errors.get("last_30m", 0) == 0 else "⚠️"

    lines = [f"🧅 *巡检 R{round_num}* {status}"]
    pos_count = positions.get("count", 0)
    if pos_count > 0:
        symbols = [p["symbol"] for p in positions.get("details", [])]
        lines.append(f"持仓: {pos_count} ({', '.join(symbols)})")
    lines.append(f"err30m: {errors.get('last_30m', 0)}")
    if summary:
        lines.append(f"_{summary[:120]}_")
    return send_tg("\n".join(lines))


def save_patrol_report(round_num: int, patrol_json: dict, summary: str) -> str:
    """保存巡检报告为 markdown 文件，返回文件路径"""
    now = datetime.now()
    filename = f"{now:%Y-%m-%d_%H-%M}_R{round_num}.md"
    filepath = PATROL_DIR / filename

    proc = patrol_json.get("process", {})
    errors = patrol_json.get("errors", {})
    positions = patrol_json.get("positions", {})
    scanner = patrol_json.get("scanner", {})
    sl = patrol_json.get("stop_loss", {})
    system = patrol_json.get("system", {})

    status = "✅" if proc.get("running") and errors.get("last_30m", 0) == 0 else "⚠️"

    lines = [
        f"# 巡检 #{round_num} — {now:%Y-%m-%d %H:%M} {status}",
        "",
        "## 系统",
        f"- 进程: {'运行中' if proc.get('running') else '❌已停止'}"
        f" | PID:{proc.get('pid')} | 内存:{proc.get('mem_mb',0)}MB",
        f"- 负载:{system.get('load_1m',0)} | 磁盘:{system.get('disk_free_gb',0)}GB"
        f" | 空闲内存:{system.get('mem_free_mb',0)}MB",
        "",
        "## 错误",
        f"- 近30分钟: {errors.get('last_30m', 0)} | 总计: {errors.get('total', 0)}",
    ]
    if errors.get("last_error"):
        lines.append(f"- 最新: `{errors['last_error'][:120]}`")

    lines += ["", "## 持仓"]
    if positions.get("count", 0) > 0:
        lines.append("| 币种 | 入场 | 峰值PNL | 止损 | 持仓时长 | A |")
        lines.append("|------|------|---------|------|----------|-----|")
        for p in positions.get("details", []):
            sl_str = f"{p['native_sl']:.6f}" if p.get("native_sl") else "⚠️无"
            lines.append(
                f"| {p['symbol']} | {p['entry']:.6f} | "
                f"{p['pnl_peak_pct']:+.2f}% | {sl_str} | "
                f"{p['hold_hours']:.1f}h | {p.get('impact_score_A', '—')} |"
            )
    else:
        lines.append("- 无持仓")

    lines += [
        "", "## Scanner",
        f"- 最近扫描: {scanner.get('last_scan','?')} ({scanner.get('age_min','?')}分钟前)",
        "", "## 止损",
        f"- 今日挂单: {sl.get('placed_today',0)} | 消失: {sl.get('gone_today',0)}",
        "", "## 总结",
        summary,
    ]

    filepath.write_text("\n".join(lines), encoding="utf-8")
    return str(filepath)


def append_metrics(round_num: int, patrol_json: dict) -> None:
    """追加一行指标到 metrics.jsonl"""
    proc = patrol_json.get("process", {})
    errors = patrol_json.get("errors", {})
    positions = patrol_json.get("positions", {})
    sl = patrol_json.get("stop_loss", {})
    system = patrol_json.get("system", {})

    total_pnl = sum(p.get("pnl_peak_pct", 0) for p in positions.get("details", []))

    record = {
        "ts": time.time(),
        "ts_str": datetime.now().strftime("%Y-%m-%d %H:%M"),
        "round": round_num,
        "running": proc.get("running", False),
        "mem_mb": proc.get("mem_mb", 0),
        "errors_30m": errors.get("last_30m", 0),
        "positions": positions.get("count", 0),
        "pnl_sum_pct": round(total_pnl, 2),
        "sl_placed": sl.get("placed_today", 0),
        "sl_gone": sl.get("gone_today", 0),
        "disk_gb": system.get("disk_free_gb", 0),
        "load": system.get("load_1m", 0),
        "trades_today": patrol_json.get("trades_today", 0),
    }
    with open(METRICS_FILE, "a", encoding="utf-8") as f:
        f.write(json.dumps(record, ensure_ascii=False) + "\n")


def get_recent_reports(n: int = 3) -> list[str]:
    """读取最近 N 份巡检报告内容"""
    files = sorted(PATROL_DIR.glob("*.md"), reverse=True)[:n]
    results = []
    for fp in reversed(files):
        results.append(fp.read_text(encoding="utf-8"))
    return results


def get_trade_stats(days: int = 7) -> dict:
    """统计最近 N 天的交易数据"""
    if not TRADES_FILE.exists():
        return {"total": 0, "message": "无交易记录"}

    cutoff = time.time() - days * 86400
    opens, closes = [], []

    with open(TRADES_FILE, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                t = json.loads(line)
            except json.JSONDecodeError:
                continue
            if t.get("ts", 0) < cutoff:
                continue
            if t.get("action") == "open":
                opens.append(t)
            elif t.get("action") == "close":
                closes.append(t)

    if not closes:
        return {
            "total_opens": len(opens),
            "total_closes": 0,
            "message": f"近{days}天 开仓{len(opens)}笔 / 平仓0笔",
        }

    wins = [c for c in closes if c.get("pnl_usdt", 0) >= 0]
    losses = [c for c in closes if c.get("pnl_usdt", 0) < 0]
    total_pnl = sum(c.get("pnl_usdt", 0) for c in closes)
    avg_hold = sum(c.get("hold_seconds", 0) for c in closes) / len(closes) / 3600

    avg_win = sum(c.get("pnl_pct", 0) for c in wins) / len(wins) * 100 if wins else 0
    avg_loss = sum(c.get("pnl_pct", 0) for c in losses) / len(losses) * 100 if losses else 0

    # 优先正式字段 impact_score_A；旧样本仍带 v4_score，分开计数避免两套量纲静默混算。
    a_scores = [c["impact_score_A"] for c in closes if c.get("impact_score_A")]
    legacy_scores = [
        c["v4_score"] for c in closes
        if not c.get("impact_score_A") and c.get("v4_score")
    ]
    a_stats = {}
    if a_scores:
        a_stats = {
            "avg_impact_score_A": round(sum(a_scores) / len(a_scores), 2),
            "sample_count": len(a_scores),
            "high_score_trades": sum(1 for s in a_scores if s >= 6),
            "low_score_trades": sum(1 for s in a_scores if s < 5),
        }
        if legacy_scores:
            a_stats["legacy_v4_sample_count"] = len(legacy_scores)

    sl_trades = [c for c in closes if c.get("sl_slippage_pct") is not None and c.get("sl_slippage_pct") != 0]
    slippage_stats = {}
    if sl_trades:
        slippages = [t["sl_slippage_pct"] for t in sl_trades]
        slippage_stats = {
            "sl_trade_count": len(sl_trades),
            "avg_slippage_pct": round(sum(slippages) / len(slippages), 4),
            "max_slippage_pct": round(min(slippages), 4),
        }

    result = {
        "days": days,
        "total_opens": len(opens),
        "total_closes": len(closes),
        "wins": len(wins),
        "losses": len(losses),
        "win_rate": round(len(wins) / len(closes) * 100, 1) if closes else 0,
        "total_pnl_usdt": round(total_pnl, 2),
        "avg_win_pct": round(avg_win, 2),
        "avg_loss_pct": round(avg_loss, 2),
        "avg_hold_hours": round(avg_hold, 1),
        "profit_factor": round(abs(sum(c.get("pnl_usdt", 0) for c in wins)) /
                                abs(sum(c.get("pnl_usdt", 0) for c in losses)), 2)
                         if losses and sum(c.get("pnl_usdt", 0) for c in losses) != 0 else float("inf"),
    }
    if a_stats:
        result["a_analysis"] = a_stats
    if slippage_stats:
        result["slippage_analysis"] = slippage_stats
    return result


def generate_daily_summary() -> str:
    """生成每日摘要"""
    stats = get_trade_stats(1)
    now = datetime.now()
    filepath = DAILY_DIR / f"{now:%Y-%m-%d}.md"

    lines = [
        f"# 每日摘要 — {now:%Y-%m-%d}",
        "",
        f"## 交易统计",
        f"- 开仓: {stats.get('total_opens', 0)} | 平仓: {stats.get('total_closes', 0)}",
        f"- 胜率: {stats.get('win_rate', 0)}% ({stats.get('wins', 0)}W/{stats.get('losses', 0)}L)",
        f"- 总PNL: {stats.get('total_pnl_usdt', 0):+.2f} USDT",
        f"- 平均盈利: {stats.get('avg_win_pct', 0):+.2f}% | 平均亏损: {stats.get('avg_loss_pct', 0):+.2f}%",
        f"- 盈亏比: {stats.get('profit_factor', 0)}",
        f"- 平均持仓: {stats.get('avg_hold_hours', 0)}h",
    ]

    metrics = _read_today_metrics()
    if metrics:
        max_err = max(m.get("errors_30m", 0) for m in metrics)
        avg_mem = sum(m.get("mem_mb", 0) for m in metrics) / len(metrics)
        lines += [
            "", "## 系统健康",
            f"- 巡检轮次: {len(metrics)}",
            f"- 最高30分钟错误: {max_err}",
            f"- 平均内存: {avg_mem:.1f}MB",
        ]

    filepath.write_text("\n".join(lines), encoding="utf-8")
    return str(filepath)


def update_patrol_state(
    round_num: int,
    summary: str,
    pending_issues: list[str] | None = None,
    model: str = "unknown",
) -> None:
    """更新跨会话巡检状态文件，供 auto_trigger 和新会话 Phase 0 读取"""
    old: dict = {}
    if STATE_FILE.exists():
        try:
            old = json.loads(STATE_FILE.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError):
            pass

    prev_ok = old.get("consecutive_ok", 0)
    is_ok = not pending_issues or all("L0" in summary for _ in [1])
    consecutive = (prev_ok + 1) if is_ok else 0

    state = {
        "last_round": round_num,
        "last_time": datetime.now().strftime("%Y-%m-%d %H:%M"),
        "last_model": model,
        "pending_issues": pending_issues or [],
        "last_summary": summary[:200],
        "consecutive_ok": consecutive,
    }
    tmp = STATE_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")
    import os
    os.replace(str(tmp), str(STATE_FILE))


def read_patrol_state() -> dict:
    """读取巡检状态（供 auto_trigger 和 AI Phase 0 使用）"""
    if not STATE_FILE.exists():
        return {}
    try:
        return json.loads(STATE_FILE.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError):
        return {}


def detect_anomalies(hours: int = 6) -> list[str]:
    """检测最近 N 小时的指标异常趋势"""
    if not METRICS_FILE.exists():
        return []
    cutoff = time.time() - hours * 3600
    records = []
    with open(METRICS_FILE, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                r = json.loads(line)
                if r.get("ts", 0) >= cutoff:
                    records.append(r)
            except json.JSONDecodeError:
                continue

    if len(records) < 3:
        return []

    alerts = []

    mem_values = [r.get("mem_mb", 0) for r in records if r.get("mem_mb", 0) > 0]
    if len(mem_values) >= 3:
        first_half = mem_values[:len(mem_values)//2]
        second_half = mem_values[len(mem_values)//2:]
        avg_first = sum(first_half) / len(first_half)
        avg_second = sum(second_half) / len(second_half)
        if avg_first > 0 and (avg_second - avg_first) / avg_first > 0.3:
            alerts.append(
                f"内存趋势上升: {avg_first:.1f}MB → {avg_second:.1f}MB "
                f"(+{(avg_second-avg_first)/avg_first*100:.0f}%)"
            )

    err_values = [r.get("errors_30m", 0) for r in records]
    if len(err_values) >= 3:
        recent_errs = err_values[-3:]
        if all(e > 0 for e in recent_errs):
            alerts.append(
                f"连续3轮有错误: {recent_errs}"
            )

    sl_placed = [r.get("sl_placed", 0) for r in records]
    sl_gone = [r.get("sl_gone", 0) for r in records]
    if sl_placed and sl_gone:
        total_placed = max(sl_placed)
        total_gone = max(sl_gone)
        if total_placed > 50 and total_gone > 0:
            ratio = total_gone / total_placed
            if ratio > 0.99:
                alerts.append(
                    f"止损消失率过高: {total_gone}/{total_placed} "
                    f"({ratio*100:.0f}%)"
                )

    return alerts


def add_pending_task(task: str, severity: str = "L1", model: str = "unknown") -> None:
    """添加待处理任务（供非 Opus 模型写入，Opus 模型读取处理）"""
    tasks = read_pending_tasks()
    tasks.append({
        "task": task,
        "severity": severity,
        "created_by": model,
        "created_at": datetime.now().strftime("%Y-%m-%d %H:%M"),
        "status": "pending",
    })
    tmp = TASKS_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(tasks, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(str(tmp), str(TASKS_FILE))


def read_pending_tasks() -> list[dict]:
    """读取待处理任务列表"""
    if not TASKS_FILE.exists():
        return []
    try:
        data = json.loads(TASKS_FILE.read_text(encoding="utf-8"))
        return [t for t in data if t.get("status") == "pending"]
    except (json.JSONDecodeError, OSError):
        return []


def resolve_task(index: int, resolved_by: str = "unknown") -> bool:
    """标记任务为已处理"""
    if not TASKS_FILE.exists():
        return False
    try:
        tasks = json.loads(TASKS_FILE.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError):
        return False
    pending = [i for i, t in enumerate(tasks) if t.get("status") == "pending"]
    if index < 0 or index >= len(pending):
        return False
    tasks[pending[index]]["status"] = "resolved"
    tasks[pending[index]]["resolved_by"] = resolved_by
    tasks[pending[index]]["resolved_at"] = datetime.now().strftime("%Y-%m-%d %H:%M")
    tmp = TASKS_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(tasks, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(str(tmp), str(TASKS_FILE))
    return True


def _read_today_metrics() -> list[dict]:
    if not METRICS_FILE.exists():
        return []
    today = datetime.now().strftime("%Y-%m-%d")
    results = []
    with open(METRICS_FILE, "r", encoding="utf-8") as f:
        for line in f:
            if today in line:
                try:
                    results.append(json.loads(line))
                except json.JSONDecodeError:
                    pass
    return results


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "help"

    if cmd == "save":
        import argparse as _ap
        p = _ap.ArgumentParser()
        p.add_argument("_cmd")
        p.add_argument("--round", type=int, required=True)
        p.add_argument("--summary", type=str, required=True)
        p.add_argument("--issues", type=str, default="",
                        help="逗号分隔的待关注问题")
        p.add_argument("--model", type=str, default="unknown")
        a = p.parse_args()
        import subprocess as _sp
        r = _sp.run(["bash", str(PROJECT_DIR / "ops" / "monitor.sh"), "patrol"],
                     capture_output=True, text=True, cwd=str(PROJECT_DIR))
        try:
            patrol_data = json.loads(r.stdout)
        except json.JSONDecodeError:
            print(f"[ERROR] monitor.sh patrol 输出无法解析: {r.stdout[:200]}")
            sys.exit(1)
        path = save_patrol_report(a.round, patrol_data, a.summary)
        append_metrics(a.round, patrol_data)
        issues = [x.strip() for x in a.issues.split(",") if x.strip()] if a.issues else []
        update_patrol_state(a.round, a.summary, issues, a.model)
        tg_ok = send_patrol_tg(a.round, patrol_data, a.summary)
        print(f"Report: {path}")
        print(f"State:  {STATE_FILE}")
        print(f"TG:     {'sent' if tg_ok else 'skipped'}")

    elif cmd == "state":
        state = read_patrol_state()
        if state:
            print(json.dumps(state, indent=2, ensure_ascii=False))
        else:
            print("{}")

    elif cmd == "recent":
        n = int(sys.argv[2]) if len(sys.argv) > 2 else 3
        reports = get_recent_reports(n)
        for r in reports:
            print(r)
            print("---")

    elif cmd == "trade-stats":
        days = int(sys.argv[2]) if len(sys.argv) > 2 else 7
        stats = get_trade_stats(days)
        print(json.dumps(stats, indent=2, ensure_ascii=False))

    elif cmd == "daily":
        path = generate_daily_summary()
        print(f"Daily summary saved to: {path}")

    elif cmd == "metrics":
        metrics = _read_today_metrics()
        print(f"Today's metrics: {len(metrics)} entries")
        for m in metrics[-5:]:
            print(json.dumps(m, ensure_ascii=False))

    elif cmd == "anomalies":
        hours = int(sys.argv[2]) if len(sys.argv) > 2 else 6
        alerts = detect_anomalies(hours)
        if alerts:
            print(f"⚠️ 近{hours}小时异常:")
            for a in alerts:
                print(f"  - {a}")
        else:
            print(f"✅ 近{hours}小时无异常趋势")

    elif cmd == "tasks":
        tasks = read_pending_tasks()
        if tasks:
            print(f"📋 待处理任务 ({len(tasks)}):")
            for i, t in enumerate(tasks):
                print(f"  [{i}] [{t['severity']}] {t['task']} ({t['created_by']} @ {t['created_at']})")
        else:
            print("✅ 无待处理任务")

    elif cmd == "add-task":
        task_text = " ".join(sys.argv[2:]) if len(sys.argv) > 2 else ""
        if not task_text:
            print("用法: python3 patrol_report.py add-task '任务描述'")
            sys.exit(1)
        add_pending_task(task_text, "L1")
        print(f"✅ 任务已添加: {task_text}")

    elif cmd == "resolve-task":
        idx = int(sys.argv[2]) if len(sys.argv) > 2 else 0
        ok = resolve_task(idx)
        print(f"{'✅ 已处理' if ok else '❌ 失败'}")

    else:
        print(__doc__)
