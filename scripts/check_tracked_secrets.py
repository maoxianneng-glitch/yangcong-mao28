#!/usr/bin/env python3
"""检查 Git 当前快照中的实盘凭据；只报告位置和键名，绝不回显值。"""
from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parent.parent
ALLOWED_ENV_FILES = {".env.example"}
SECRET_KEYS = {
    "BINANCE_API_KEY",
    "BINANCE_API_SECRET",
    "TELEGRAM_BOT_TOKEN",
    "DASHBOARD_API_TOKEN",
    "DASHBOARD_TOKEN",
}
PLACEHOLDERS = {
    "",
    "changeme",
    "change-me",
    "example",
    "placeholder",
    "replace_me",
    "your_api_key",
    "your_api_secret",
    "your_token",
}
ASSIGNMENT = re.compile(
    rb"(?m)^\s*(?:export\s+)?([A-Z][A-Z0-9_]*)\s*=\s*([^\r\n#]*)"
)


def tracked_files() -> list[str]:
    result = subprocess.run(
        ["git", "ls-files", "-z"], cwd=ROOT, check=True,
        stdout=subprocess.PIPE,
    )
    return [part.decode("utf-8", "surrogateescape") for part in result.stdout.split(b"\0") if part]


def normalized_value(raw: bytes) -> str:
    value = raw.strip().strip(b"\"'").decode("utf-8", "ignore").strip()
    return value.lower()


def main() -> int:
    findings: list[str] = []
    for relative in tracked_files():
        path = Path(relative)
        if path.name.startswith(".env") and path.as_posix() not in ALLOWED_ENV_FILES:
            findings.append(f"{relative}: tracked env file is forbidden")
        full_path = ROOT / path
        try:
            payload = full_path.read_bytes()
        except OSError:
            continue
        for match in ASSIGNMENT.finditer(payload):
            key = match.group(1).decode("ascii", "ignore")
            if key not in SECRET_KEYS:
                continue
            value = normalized_value(match.group(2))
            if (
                value in PLACEHOLDERS
                or value.startswith("${")
                or (value.startswith("your_") and value.endswith("_here"))
            ):
                continue
            line = payload.count(b"\n", 0, match.start()) + 1
            findings.append(f"{relative}:{line}: non-placeholder {key}")
    if findings:
        print("Tracked secret check failed (values are intentionally redacted):", file=sys.stderr)
        for finding in findings:
            print(f"- {finding}", file=sys.stderr)
        return 1
    print("Tracked secret check passed; no values were printed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
