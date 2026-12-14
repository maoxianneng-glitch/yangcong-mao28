"""
自治运维自动触发器 v3
每隔 INTERVAL 分钟向 CursorMCP 插件注入巡检触发消息

改进 v3:
- 间隔热调整：.env 中 AUTO_PATROL_INTERVAL_MIN=N 修改后下一轮自动生效
- 注入富上下文消息（附带上轮摘要 + 待关注问题 + 模型权限提醒）
- 消费检测：连续 N 轮未消费时降频 + TG 告警
- 队列去重：只保留最新一条巡检消息

原理：CursorMCP 插件通过 ~/.moyu-message/<id>/queue.json 文件接收消息
      MCP Server 每 100ms 轮询此文件，发现新消息后返回给 AI

.env 热配置:
  AUTO_PATROL_ENABLED=true/false     # 开关（每轮读取）
  AUTO_PATROL_INTERVAL_MIN=2         # 间隔分钟数（每轮读取，无需重启）

用法:
  python3 auto_trigger.py              # 默认每10分钟触发（或读 .env 配置）
  python3 auto_trigger.py --interval 5 # 初始5分钟（后续由 .env 热覆盖）
  python3 auto_trigger.py --once       # 立即触发一次
  python3 auto_trigger.py --stop       # 发送停止指令
  python3 auto_trigger.py --on         # 打开自治巡检开关（修改.env）
  python3 auto_trigger.py --off        # 关闭自治巡检开关（修改.env）
  python3 auto_trigger.py --status     # 查看开关状态
"""
import argparse
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

# 可选：队列写入成功后发 Telegram，不必盯着 Cursor（仍须偶尔打开对话消费队列）
def _maybe_tg_after_inject(iteration: int, ts: str, queue_hint: str) -> None:
    if os.getenv("AUTO_PATROL_TG_NOTIFY", "").strip().lower() not in (
        "1", "true", "yes", "on",
    ):
        return
    token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    chat = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    if not token or not chat:
        return
    text = (
        f"🧅 *Cursor MCP 已入队* 第{iteration}轮 | `{ts}`\n"
        f"目录 `{queue_hint}`\n"
        "打开带插件的 Agent 对话即可处理（无需提前点我）。"
    )
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    body = json.dumps(
        {"chat_id": chat, "text": text, "parse_mode": "Markdown"},
        ensure_ascii=False,
    ).encode("utf-8")
    try:
        req = urllib.request.Request(
            url, data=body, headers={"Content-Type": "application/json"}, method="POST"
        )
        with urllib.request.urlopen(req, timeout=8) as resp:
            resp.read()
    except (urllib.error.URLError, TimeoutError, OSError) as e:
        print(f"[TG] 通知失败: {e}", flush=True)

PROJECT_DIR = Path(__file__).resolve().parent.parent
ENV_FILE = PROJECT_DIR / ".env"
STATE_FILE = PROJECT_DIR / "data" / "patrol_state.json"

UNCONSUMED_ALERT_THRESHOLD = 3  # 连续 N 轮未消费后降频 + TG 告警
SLOWDOWN_MULTIPLIER = 3         # 降频倍率（10min → 30min）
CALM_OK_THRESHOLD = 6           # 连续正常 N 轮后降频
CALM_MULTIPLIER = 2             # 降频倍率（10min → 20min）


def _read_patrol_state() -> dict:
    """读取上轮巡检状态"""
    try:
        return json.loads(STATE_FILE.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, FileNotFoundError, OSError):
        return {}


def _build_rich_message(iteration: int, ts: str) -> str:
    """构建富上下文触发消息"""
    state = _read_patrol_state()
    lines = [f"继续下一轮自治运维迭代 (第{iteration}轮, {ts})"]
    if state:
        last_r = state.get("last_round", "?")
        summary = state.get("last_summary", "")[:100]
        lines.append(f"[上轮R{last_r}] {summary}")
        issues = state.get("pending_issues", [])
        if issues:
            lines.append(f"[待关注] {', '.join(issues[:5])}")
    lines.append("[提醒] 先读 AGENTS.md 与 docs/改码边界.md 确认权限")
    return "\n".join(lines)


def _count_unconsumed_patrol(queue_file: Path) -> int:
    """统计队列中未消费的巡检消息数量"""
    try:
        data = json.loads(queue_file.read_text(encoding="utf-8"))
        if not isinstance(data, list):
            return 0
        return sum(
            1 for item in data
            if isinstance(item, dict)
            and str(item.get("content", "")).startswith(AUTOMATION_PREFIX)
        )
    except (json.JSONDecodeError, FileNotFoundError, OSError):
        return 0


def _tg_unconsumed_alert(unconsumed_rounds: int) -> None:
    """发送「队列未消费」告警到 Telegram"""
    token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    chat = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    if not token or not chat:
        return
    text = (
        f"⚠️ *巡检消息连续 {unconsumed_rounds} 轮未被消费*\n"
        "Cursor 对话可能未打开或 AI 未在监听。\n"
        "已自动降频，请检查 Cursor 对话窗口。"
    )
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    body = json.dumps(
        {"chat_id": chat, "text": text, "parse_mode": "Markdown"},
        ensure_ascii=False,
    ).encode("utf-8")
    try:
        req = urllib.request.Request(
            url, data=body, headers={"Content-Type": "application/json"}, method="POST"
        )
        with urllib.request.urlopen(req, timeout=8) as resp:
            resp.read()
    except (urllib.error.URLError, TimeoutError, OSError) as e:
        print(f"[TG] 未消费告警失败: {e}", flush=True)


def _read_env_flag() -> bool:
    """从 .env 文件实时读取 AUTO_PATROL_ENABLED（每轮刷新，支持热切换）"""
    try:
        text = ENV_FILE.read_text(encoding="utf-8")
        m = re.search(r"^AUTO_PATROL_ENABLED\s*=\s*(.+)$", text, re.MULTILINE)
        if m:
            val = m.group(1).strip().lower()
            return val in ("true", "1", "yes", "on")
        return True
    except Exception:
        return True


def _read_env_interval(default: int) -> int:
    """从 .env 实时读取 AUTO_PATROL_INTERVAL_MIN（分钟），支持热调整"""
    try:
        text = ENV_FILE.read_text(encoding="utf-8")
        m = re.search(r"^AUTO_PATROL_INTERVAL_MIN\s*=\s*(\d+)", text, re.MULTILINE)
        if m:
            v = int(m.group(1))
            return max(1, v)
        return default
    except Exception:
        return default


def _set_env_flag(enabled: bool) -> None:
    """修改 .env 中的 AUTO_PATROL_ENABLED"""
    try:
        text = ENV_FILE.read_text(encoding="utf-8")
        new_val = "true" if enabled else "false"
        if "AUTO_PATROL_ENABLED" in text:
            text = re.sub(
                r"^AUTO_PATROL_ENABLED\s*=\s*.+$",
                f"AUTO_PATROL_ENABLED={new_val}",
                text, flags=re.MULTILINE
            )
        else:
            text += f"\nAUTO_PATROL_ENABLED={new_val}\n"
        ENV_FILE.write_text(text, encoding="utf-8")
    except Exception as e:
        print(f"修改 .env 失败: {e}")


def is_patrol_enabled() -> bool:
    return _read_env_flag()


def find_queue_file() -> Path | None:
    """选取 ~/.moyu-message/*/queue.json 中 **最近修改** 的一个。

    不能只用「第一个子目录」：Cursor 重连后可能在新建会话目录里放 queue，
    触发器若一直写旧路径，插件读新路径 → 表现为「又触发不了」。"""
    base = Path.home() / ".moyu-message"
    if not base.exists():
        return None
    candidates: list[Path] = []
    for d in base.iterdir():
        if d.is_dir():
            qf = d / "queue.json"
            if qf.exists():
                candidates.append(qf)
    if not candidates:
        return None
    return max(candidates, key=lambda p: p.stat().st_mtime)


AUTOMATION_PREFIX = "继续下一轮自治运维迭代"


def inject_message(queue_file: Path, text: str, *, compact_automation: bool = True) -> bool:
    """写入队列。若 compact_automation 且本条为自治迭代文案，会先删掉队列里所有
    未消费的旧「继续下一轮…」项，只保留最新一轮 —— 避免 FIFO 堆积导致永远追不上、
    或用户误以为「第 N 轮没触发」（其实已写入但在队尾）。"""
    try:
        try:
            existing = json.loads(queue_file.read_text(encoding="utf-8"))
            if not isinstance(existing, list):
                existing = []
        except (json.JSONDecodeError, FileNotFoundError):
            existing = []

        strip_auto = False
        if compact_automation and text.startswith(AUTOMATION_PREFIX):
            strip_auto = True
        if compact_automation and "停止自治运维" in text:
            strip_auto = True
        if strip_auto:
            existing = [
                item for item in existing
                if not (
                    isinstance(item, dict)
                    and str(item.get("content", "")).startswith(AUTOMATION_PREFIX)
                )
            ]

        existing.append({"type": "text", "content": text})

        tmp = queue_file.with_suffix(".tmp")
        tmp.write_text(json.dumps(existing, ensure_ascii=False), encoding="utf-8")
        os.replace(str(tmp), str(queue_file))
        return True
    except Exception as e:
        print(f"[{time.strftime('%H:%M:%S')}] 注入失败: {e}", flush=True)
        return False


def main():
    parser = argparse.ArgumentParser(description="自治运维自动触发器")
    parser.add_argument("--interval", type=int, default=10, help="触发间隔（分钟）")
    parser.add_argument("--once", action="store_true", help="立即触发一次")
    parser.add_argument("--stop", action="store_true", help="发送停止指令")
    parser.add_argument("--on", action="store_true", help="打开自治巡检开关")
    parser.add_argument("--off", action="store_true", help="关闭自治巡检开关")
    parser.add_argument("--status", action="store_true", help="查看开关状态")
    args = parser.parse_args()

    if args.on:
        _set_env_flag(True)
        print("✅ 自治巡检已开启 (.env AUTO_PATROL_ENABLED=true)")
        return

    if args.off:
        _set_env_flag(False)
        print("⏸️ 自治巡检已关闭 (.env AUTO_PATROL_ENABLED=false)")
        return

    if args.status:
        enabled = _read_env_flag()
        state = "开启 ✅" if enabled else "关闭 ⏸️"
        print(f"自治巡检状态: {state}")
        print(f"配置文件: {ENV_FILE}")
        return

    queue_file = find_queue_file()
    if not queue_file:
        print("未找到 CursorMCP 插件的 queue.json 文件")
        print("请确保 CursorMCP 插件已安装并启用")
        sys.exit(1)

    print(f"队列文件: {queue_file}", flush=True)

    if args.stop:
        ok = inject_message(queue_file, "停止自治运维，输出最终总结")
        print("✅ 停止指令已发送" if ok else "❌ 发送失败")
        return

    if args.once:
        ts = time.strftime("%Y-%m-%d %H:%M:%S")
        msg = _build_rich_message(0, ts)
        ok = inject_message(queue_file, msg)
        print("✅ 已触发" if ok else "❌ 触发失败")
        if ok:
            print(f"消息:\n{msg}")
        return

    print(f"自治运维触发器 v3 启动 | 初始间隔: {args.interval}分钟（可通过 .env AUTO_PATROL_INTERVAL_MIN 热调整）", flush=True)
    print("特性: 富上下文 / 消费检测 / 自动降频 / 热调间隔", flush=True)
    print("按 Ctrl+C 停止\n", flush=True)

    iteration = 0
    skip_count = 0
    unconsumed_streak = 0  # 连续未消费轮数
    alerted_unconsumed = False
    _last_reported_interval = 0
    while True:
        try:
            base_interval = _read_env_interval(args.interval)
            effective_interval = base_interval
            if unconsumed_streak >= UNCONSUMED_ALERT_THRESHOLD:
                effective_interval = base_interval * SLOWDOWN_MULTIPLIER
            else:
                state = _read_patrol_state()
                consecutive = state.get("consecutive_ok", 0)
                if consecutive >= CALM_OK_THRESHOLD:
                    effective_interval = base_interval * CALM_MULTIPLIER
            if base_interval != _last_reported_interval:
                print(
                    f"[{time.strftime('%H:%M:%S')}] ⏱️ 基础间隔: {base_interval}分钟"
                    f"（.env AUTO_PATROL_INTERVAL_MIN）",
                    flush=True,
                )
                _last_reported_interval = base_interval
            time.sleep(effective_interval * 60)
            iteration += 1

            queue_file = find_queue_file()
            if not queue_file:
                print(
                    f"[{time.strftime('%H:%M:%S')}] ⚠️ 未找到 queue.json，"
                    f"请打开 Cursor 插件会话后再试",
                    flush=True,
                )
                continue

            if not is_patrol_enabled():
                skip_count += 1
                if skip_count % 6 == 1:
                    print(
                        f"[{time.strftime('%H:%M:%S')}] ⏸️ 自治巡检已关闭，跳过第{iteration}轮",
                        flush=True,
                    )
                continue
            skip_count = 0

            pending = _count_unconsumed_patrol(queue_file)
            if pending > 0:
                unconsumed_streak += 1
                print(
                    f"[{time.strftime('%H:%M:%S')}] 📬 队列有 {pending} 条未消费巡检消息"
                    f"（连续{unconsumed_streak}轮）",
                    flush=True,
                )
                if unconsumed_streak >= UNCONSUMED_ALERT_THRESHOLD and not alerted_unconsumed:
                    _tg_unconsumed_alert(unconsumed_streak)
                    alerted_unconsumed = True
                    print(
                        f"[{time.strftime('%H:%M:%S')}] ⏳ 已降频至"
                        f" {base_interval * SLOWDOWN_MULTIPLIER}分钟/轮",
                        flush=True,
                    )
            else:
                if unconsumed_streak > 0:
                    print(
                        f"[{time.strftime('%H:%M:%S')}] ✅ 队列已清空，恢复正常频率",
                        flush=True,
                    )
                unconsumed_streak = 0
                alerted_unconsumed = False

            ts = time.strftime("%Y-%m-%d %H:%M:%S")
            msg = _build_rich_message(iteration, ts)
            ok = inject_message(queue_file, msg)
            status = "✅" if ok else "❌"
            qhint = f"{queue_file.parent.name}/{queue_file.name}"
            mode = ""
            if unconsumed_streak >= UNCONSUMED_ALERT_THRESHOLD:
                mode = " [降频:未消费]"
            elif effective_interval > base_interval:
                mode = f" [降噪:连续{_read_patrol_state().get('consecutive_ok', 0)}轮OK]"
            print(
                f"[{ts}] {status} 第{iteration}轮 → {queue_file.name} ({queue_file.parent.name})"
                f" | 间隔:{effective_interval}min{mode}",
                flush=True,
            )
            if ok:
                _maybe_tg_after_inject(iteration, ts, qhint)
        except KeyboardInterrupt:
            print("\n触发器已停止")
            break


if __name__ == "__main__":
    main()
