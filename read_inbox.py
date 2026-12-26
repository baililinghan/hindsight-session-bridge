#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""读取收件箱里的未读纸条。

方案 B：已读位置只存在 read_state.json，只由本工具写。
watermark.json 只读，用来取 inbox_total；第一次还没有 read_state.json 时，
再从里面只读一次旧的 inbox_read_upto 作为初值。
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent


def configure_stdout() -> None:
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8")
        except Exception:
            pass


def load_json(path: Path) -> dict | None:
    if not path.exists():
        return None
    last_err = None
    raw = None
    for _attempt in range(8):
        try:
            raw = path.read_text(encoding="utf-8")
            last_err = None
            break
        except PermissionError as exc:
            # 桥正在替换 watermark.json 时，Windows 可能短暂拒绝打开。
            last_err = exc
            time.sleep(0.05)
    if last_err is not None:
        raise last_err
    data = json.loads(raw)
    if not isinstance(data, dict):
        raise SystemExit(f"{path.name} 不是 JSON 对象")
    return data


def as_int(value, default: int = 0) -> int:
    if value is None or isinstance(value, bool):
        return default
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def read_inbox_rows(path: Path) -> list[dict | str]:
    """非空行按出现顺序编号，从 1 开始，与桥的 inbox_line_count 一致。"""
    rows: list[dict | str] = []
    if not path.exists():
        return rows
    with path.open("r", encoding="utf-8") as fh:
        for line in fh:
            text = line.strip()
            if not text:
                continue
            try:
                item = json.loads(text)
            except json.JSONDecodeError:
                rows.append(text)
                continue
            rows.append(item if isinstance(item, dict) else text)
    return rows


def note_time(item: dict | str) -> str:
    if not isinstance(item, dict):
        return "无时间"
    when = item.get("received_at")
    if not when:
        return "无时间"
    if isinstance(when, str):
        return when.replace("T", " ")[:19]
    return str(when)


def note_seq(item: dict | str) -> str:
    if not isinstance(item, dict) or item.get("seq") is None:
        return "-"
    return str(item.get("seq"))


def note_text(item: dict | str) -> str:
    if not isinstance(item, dict):
        return item
    value = item.get("text")
    if value is None:
        value = item.get("content")
    if value is None:
        return ""
    if not isinstance(value, str):
        return str(value)
    return value


def current_upto(read_state_path: Path, watermark_path: Path) -> tuple[int, str]:
    if read_state_path.exists():
        data = load_json(read_state_path) or {}
        return as_int(data.get("inbox_read_upto"), 0), "read_state.json"
    # 首次：只读 watermark.json 里的旧值，不写它。
    if watermark_path.exists():
        data = load_json(watermark_path) or {}
        if "inbox_read_upto" in data and data.get("inbox_read_upto") is not None:
            return as_int(data.get("inbox_read_upto"), 0), "watermark.json 旧值"
    return 0, "默认 0"


def inbox_total_of(watermark_path: Path) -> int | None:
    if not watermark_path.exists():
        return None
    data = load_json(watermark_path) or {}
    if "inbox_total" not in data or data.get("inbox_total") is None:
        return None
    return as_int(data.get("inbox_total"), 0)


def save_read_state(path: Path, upto: int) -> None:
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps({"inbox_read_upto": upto}, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    last_err = None
    for _attempt in range(8):
        try:
            os.replace(tmp, path)
            last_err = None
            break
        except PermissionError as exc:
            last_err = exc
            time.sleep(0.05)
    if last_err is not None:
        raise last_err


def main() -> int:
    configure_stdout()
    parser = argparse.ArgumentParser(description="查看收件箱里的未读纸条")
    parser.add_argument("--peek", action="store_true", help="只看不动已读位置")
    parser.add_argument("--dir", default=str(HERE), help="收件箱所在目录，默认是本脚本所在目录")
    args = parser.parse_args()

    base = Path(args.dir)
    inbox_path = base / "thoughts_inbox.jsonl"
    watermark_path = base / "watermark.json"
    read_state_path = base / "read_state.json"

    rows = read_inbox_rows(inbox_path)
    latest = len(rows)
    upto, source = current_upto(read_state_path, watermark_path)
    total = inbox_total_of(watermark_path)
    unread_rows = [(idx, item) for idx, item in enumerate(rows, start=1) if idx > upto]

    if total is None:
        unread_text = "未知（watermark.json 没有 inbox_total）"
    else:
        unread_text = str(total - upto)

    print(f"inbox_total={'-' if total is None else total} inbox_read_upto={upto}（来自 {source}） 未读={unread_text} 收件箱行数={latest}")
    if not unread_rows:
        print("没有未读纸条")
    for idx, item in unread_rows:
        print(f"--- 行 {idx} | 时间 {note_time(item)} | seq {note_seq(item)} ---")
        print(note_text(item))

    if args.peek:
        print("peek：已读位置未推进")
        return 0

    save_read_state(read_state_path, latest)
    if total is None:
        after = "未知"
    else:
        after = str(total - latest)
    print(f"已读位置已推进到 {latest}，推进后未读={after}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
