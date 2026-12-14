"""实盘主进程的一次性启动授权。"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import secrets
import stat
import time
from pathlib import Path


_DEFAULT_AUTH_PATH = "/tmp/yc_live_start_auth.json"
_DEFAULT_LEASE_PATH = "/tmp/yc_live_restart.lease"
_DEFAULT_TELEGRAM_TICKET_PATH = "/tmp/yc_telegram_restart_ticket.json"
_AUTH_TTL_SECONDS = 60
_TELEGRAM_TICKET_TTL_SECONDS = 30
_LEASE_HEARTBEAT_MAX_AGE_SECONDS = 2 * 3600
_LEGACY_LEASE_MAX_AGE_SECONDS = 24 * 3600
_LEASE_HEARTBEAT_INTERVAL_SECONDS = 60
_ALLOWED_REASONS = {
    "operator", "telegram_operator", "watchdog_crash", "watchdog_uptime",
}


def _auth_path() -> Path:
    return Path(os.environ.get("YC_LIVE_START_AUTH_PATH", _DEFAULT_AUTH_PATH))


def _lease_path() -> Path:
    return Path(os.environ.get("YC_LIVE_RESTART_LEASE_PATH", _DEFAULT_LEASE_PATH))


def _telegram_ticket_path() -> Path:
    return Path(
        os.environ.get(
            "YC_TELEGRAM_RESTART_TICKET_PATH", _DEFAULT_TELEGRAM_TICKET_PATH,
        )
    )


def _boot_id() -> str:
    path = Path(os.environ.get(
        "YC_BOOT_ID_PATH", "/proc/sys/kernel/random/boot_id"
    ))
    try:
        return path.read_text(encoding="utf-8").strip()
    except OSError:
        return ""


def _write_private_json(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.{secrets.token_hex(4)}")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, ensure_ascii=True)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, path)
        os.chmod(path, 0o600)
    finally:
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            pass


def _private_regular_file(path: Path) -> bool:
    try:
        info = path.lstat()
    except OSError:
        return False
    return (
        stat.S_ISREG(info.st_mode)
        and info.st_uid == os.getuid()
        and stat.S_IMODE(info.st_mode) == 0o600
    )


def grant_restart_lease() -> None:
    now = time.time()
    _write_private_json(
        _lease_path(),
        {
            "uid": os.getuid(),
            "granted_at": now,
            "heartbeat_at": now,
            "boot_id": _boot_id(),
            "session_id": secrets.token_hex(16),
            "version": 2,
        },
    )


def grant_telegram_restart_ticket() -> None:
    """授权过的 Telegram 确认回调签发一次短票据。

    这里只证明“刚发生过一次明确确认”；真正启动仍要再签发并由 main 原子消费
    私有启动票据。票据30秒过期且签发启动票据时立即删除。
    """
    _write_private_json(
        _telegram_ticket_path(),
        {"uid": os.getuid(), "issued_at": time.time(), "version": 1},
    )


def revoke_restart_lease() -> None:
    _lease_path().unlink(missing_ok=True)
    _auth_path().unlink(missing_ok=True)
    _telegram_ticket_path().unlink(missing_ok=True)


def restart_lease_active() -> bool:
    path = _lease_path()
    if not _private_regular_file(path):
        return False
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError, TypeError):
        return False
    if payload.get("uid") != os.getuid():
        return False
    now = time.time()
    version = payload.get("version")
    if version == 2:
        try:
            heartbeat_age = now - float(payload.get("heartbeat_at") or 0)
        except (TypeError, ValueError):
            return False
        return (
            bool(_boot_id())
            and payload.get("boot_id") == _boot_id()
            and bool(payload.get("session_id"))
            and 0 <= heartbeat_age <= _LEASE_HEARTBEAT_MAX_AGE_SECONDS
        )
    if version == 1:
        # 当前有仓主进程仍可能加载旧代码，给一次有限切换窗；新授权永远写 v2。
        try:
            age = now - float(payload.get("granted_at") or 0)
        except (TypeError, ValueError):
            return False
        return 0 <= age <= _LEGACY_LEASE_MAX_AGE_SECONDS
    return False


def refresh_restart_lease() -> bool:
    """由已授权主进程续活当前会话；无有效租约时不创建新授权。"""
    path = _lease_path()
    if not restart_lease_active() or not _private_regular_file(path):
        return False
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError, TypeError):
        return False
    now = time.time()
    if payload.get("version") == 1:
        payload = {
            "uid": os.getuid(),
            "granted_at": float(payload.get("granted_at") or now),
            "heartbeat_at": now,
            "boot_id": _boot_id(),
            "session_id": secrets.token_hex(16),
            "version": 2,
        }
    else:
        payload["heartbeat_at"] = now
    _write_private_json(path, payload)
    return True


async def restart_lease_heartbeat_loop() -> None:
    while True:
        refresh_restart_lease()
        await asyncio.sleep(_LEASE_HEARTBEAT_INTERVAL_SECONDS)


def _consume_telegram_restart_ticket() -> bool:
    path = _telegram_ticket_path()
    if not _private_regular_file(path):
        return False
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError, TypeError):
        payload = {}
    finally:
        path.unlink(missing_ok=True)
    try:
        age = time.time() - float(payload.get("issued_at") or 0)
    except (TypeError, ValueError):
        return False
    return (
        payload.get("uid") == os.getuid()
        and payload.get("version") == 1
        and 0 <= age <= _TELEGRAM_TICKET_TTL_SECONDS
    )


def issue_start_ticket(reason: str) -> None:
    if reason not in _ALLOWED_REASONS:
        raise ValueError(f"不允许的启动原因: {reason}")
    if reason.startswith("watchdog_") and not restart_lease_active():
        raise PermissionError("没有操作者授予的实盘恢复租约")
    if reason == "telegram_operator" and not _consume_telegram_restart_ticket():
        raise PermissionError("没有有效的一次性 Telegram 重启确认")
    _write_private_json(
        _auth_path(),
        {
            "uid": os.getuid(),
            "issued_at": time.time(),
            "reason": reason,
            "nonce": secrets.token_hex(16),
            "version": 2,
        },
    )


def consume_start_ticket() -> str | None:
    """消费一次性票据，成功返回原因；失败返回 None，票据立即作废。"""
    path = _auth_path()
    if not _private_regular_file(path):
        return None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError, TypeError):
        payload = {}
    finally:
        path.unlink(missing_ok=True)

    reason = str(payload.get("reason") or "")
    try:
        age = time.time() - float(payload.get("issued_at") or 0)
    except (TypeError, ValueError):
        return None
    if (
        payload.get("uid") != os.getuid()
        or payload.get("version") != 2
        or reason not in _ALLOWED_REASONS
        or age < 0
        or age > _AUTH_TTL_SECONDS
        or not payload.get("nonce")
    ):
        return None
    if reason.startswith("watchdog_") and not restart_lease_active():
        return None
    return reason


def _main() -> int:
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command", required=True)
    issue = sub.add_parser("issue-ticket")
    issue.add_argument("--reason", choices=sorted(_ALLOWED_REASONS), required=True)
    sub.add_parser("lease-on")
    sub.add_parser("lease-off")
    args = parser.parse_args()
    try:
        if args.command == "issue-ticket":
            issue_start_ticket(args.reason)
        elif args.command == "lease-on":
            grant_restart_lease()
        else:
            revoke_restart_lease()
    except (OSError, ValueError, PermissionError) as exc:
        print(f"live-start-auth: {exc}", file=os.sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(_main())
