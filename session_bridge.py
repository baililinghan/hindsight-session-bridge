#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""会话流主动记忆桥。

只读 Hermes 的 state.db，把水位之后新增的 user/assistant 文本消息
增量 POST 到本机 Hindsight sessions API，并把响应里的 thoughts
原样追加到 thoughts_inbox.jsonl。

不写 state.db，不改 Hermes / Hindsight 的文件。
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import sqlite3
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler
from pathlib import Path

BRIDGE_DIR = Path(__file__).resolve().parent
DEFAULT_DB = Path(os.environ.get("HERMES_STATE_DB", Path.home() / "AppData/Local/hermes/state.db"))
DEFAULT_BASE = "http://127.0.0.1:8877"
BANK = "hermes"
POLL_SECONDS = 25
APPEND_GAP_SECONDS = 1.0
MAX_MESSAGES_PER_APPEND = 50
BACKOFF_START = 1.0
BACKOFF_CAP = 60.0
LOCK_RETRY_SECONDS = 2.0
# 设计：距上次写入已过了一小段时间，才把这一批看成完整回合。
TURN_SETTLE_SECONDS = 5.0
READ_WINDOW = 500
RESERVED_SESSION_IDS = {"search"}

log = logging.getLogger("session_bridge")
_stop = False


def _now_iso() -> str:
    return datetime.now().astimezone().isoformat(timespec="seconds")


def setup_logging(log_path: Path) -> None:
    log.setLevel(logging.INFO)
    log.handlers.clear()
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
    fh = RotatingFileHandler(log_path, maxBytes=2_000_000, backupCount=3, encoding="utf-8")
    fh.setFormatter(fmt)
    log.addHandler(fh)
    sh = logging.StreamHandler(sys.stdout)
    sh.setFormatter(fmt)
    log.addHandler(sh)


def request_stop(signum, frame) -> None:  # noqa: ARG001
    global _stop
    _stop = True


def install_signals() -> None:
    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)
    if hasattr(signal, "SIGBREAK"):
        signal.signal(signal.SIGBREAK, request_stop)


def interruptible_sleep(seconds: float) -> None:
    end = time.monotonic() + max(0.0, seconds)
    while not _stop:
        left = end - time.monotonic()
        if left <= 0:
            return
        time.sleep(min(0.5, left))


def assert_local_base(base: str) -> str:
    parsed = urllib.parse.urlparse(base)
    if parsed.scheme != "http":
        raise SystemExit("base url 只允许 http")
    if parsed.hostname not in {"127.0.0.1", "localhost"}:
        raise SystemExit("对话内容只允许发往本机 127.0.0.1 / localhost")
    if parsed.path not in {"", "/"}:
        raise SystemExit("base url 不要带路径")
    return base.rstrip("/")


def db_uri(path: Path) -> str:
    # SQLite 只读 URI。mode=ro 禁止写入。
    resolved = path.resolve().as_posix()
    return "file:" + urllib.parse.quote(resolved, safe="/:") + "?mode=ro"


def connect_ro(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(db_uri(path), uri=True, timeout=2.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA query_only = ON")
    return conn


def is_locked(exc: BaseException) -> bool:
    text = str(exc).lower()
    return "locked" in text or "busy" in text


class Bridge:
    def __init__(self, db_path: Path, base_url: str, state_path: Path, inbox_path: Path, poll: float):
        self.db_path = db_path
        self.base_url = base_url
        self.state_path = state_path
        self.inbox_path = inbox_path
        self.poll = poll
        self.state = self.load_or_init_state()
        self.backoff = BACKOFF_START
        self.last_append_at = 0.0
        self.hindsight_down = False

    def load_or_init_state(self) -> dict:
        if self.state_path.exists():
            data = json.loads(self.state_path.read_text(encoding="utf-8"))
            if "last_id" not in data:
                raise RuntimeError("水位文件缺少 last_id")
            data.setdefault("acked_thoughts", {})
            data.setdefault("written_thoughts", [])
            data.setdefault("retained_thoughts", [])
            self.normalize_inbox_counters(data)
            # 方案 B：已读位置改存 read_state.json，只由 read_inbox.py 维护。
            # 桥不再把它放进内存，也不再读取或更新它。
            data.pop("inbox_read_upto", None)
            log.info(
                "载入水位 last_id=%s inbox_total=%s",
                data["last_id"],
                data.get("inbox_total"),
            )
            return data
        max_id = self.read_max_id()
        data = {
            "last_id": max_id,
            "acked_thoughts": {},
            "written_thoughts": [],
            "retained_thoughts": [],
            "inbox_total": 0,
            "first_start": _now_iso(),
            "first_start_policy": "no_watermark_file_start_at_current_max_id",
        }
        self.save_state(data)
        log.info(
            "首次启动，没有水位文件：从当前最大 messages.id=%s 开始，只转发之后的新消息",
            max_id,
        )
        return data

    def inbox_line_count(self) -> int:
        if not self.inbox_path.exists():
            return 0
        count = 0
        with self.inbox_path.open("r", encoding="utf-8") as fh:
            for line in fh:
                if line.strip():
                    count += 1
        return count

    def normalize_inbox_counters(self, data: dict) -> None:
        """兼容旧水位。不丢 last_id。桥不维护已读位置。

        只在缺少 inbox_total 的旧水位上补出 inbox_total。上一版曾把
        inbox_read_upto 当作写入计数，这种旧文件缺 inbox_total 时仍按原规则
        用它补 inbox_total；这是唯一读取该旧字段的地方，且不改它的值。
        """
        if "inbox_total" not in data or data["inbox_total"] is None:
            old_counter = data.get("inbox_read_upto")
            if old_counter is not None:
                try:
                    data["inbox_total"] = int(old_counter)
                except (TypeError, ValueError):
                    data["inbox_total"] = self.inbox_line_count()
            else:
                data["inbox_total"] = self.inbox_line_count()

    def save_state(self, data: dict | None = None) -> None:
        payload = dict(self.state if data is None else data)
        # 方案 B：内存里不再有 inbox_read_upto。磁盘上若还留着这个旧字段，
        # 原样保留它当时的值，不删除、不更新。已读位置在 read_state.json，桥不碰。
        payload.pop("inbox_read_upto", None)
        if self.state_path.exists():
            disk = None
            last_err = None
            for _attempt in range(8):
                try:
                    disk = json.loads(self.state_path.read_text(encoding="utf-8"))
                    last_err = None
                    break
                except json.JSONDecodeError:
                    # 文件存在但不是完整 JSON 时，不覆盖，避免把旧字段一起写丢。
                    raise
                except OSError as exc:
                    # Windows 上 read_inbox.py 正在读 watermark.json 时，这里可能短暂打不开。
                    # 读不到就不能判断旧字段在不在，不能当成没有而把它删掉。
                    last_err = exc
                    time.sleep(0.05)
            if last_err is not None:
                raise last_err
            if isinstance(disk, dict) and "inbox_read_upto" in disk:
                payload["inbox_read_upto"] = disk["inbox_read_upto"]
        tmp = self.state_path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        last_err = None
        for _attempt in range(8):
            try:
                os.replace(tmp, self.state_path)
                last_err = None
                break
            except PermissionError as exc:
                # 读取方正打开 watermark.json 时，Windows 会拒绝替换。稍后重试。
                last_err = exc
                time.sleep(0.05)
        if last_err is not None:
            raise last_err

    def read_max_id(self) -> int:
        while not _stop:
            try:
                conn = connect_ro(self.db_path)
                try:
                    row = conn.execute("SELECT COALESCE(MAX(id), 0) FROM messages").fetchone()
                    return int(row[0])
                finally:
                    conn.close()
            except sqlite3.OperationalError as exc:
                if is_locked(exc):
                    log.warning("state.db 锁冲突，%s 秒后重试读取最大 id", LOCK_RETRY_SECONDS)
                    interruptible_sleep(LOCK_RETRY_SECONDS)
                    continue
                raise
        return 0

    def read_new_rows(self) -> list[sqlite3.Row]:
        last_id = int(self.state["last_id"])
        while not _stop:
            try:
                conn = connect_ro(self.db_path)
                try:
                    return list(
                        conn.execute(
                            """
                            SELECT id, session_id, role, content, finish_reason, tool_calls, timestamp
                            FROM messages
                            WHERE id > ?
                            ORDER BY id
                            LIMIT ?
                            """,
                            (last_id, READ_WINDOW),
                        )
                    )
                finally:
                    conn.close()
            except sqlite3.OperationalError as exc:
                if is_locked(exc):
                    log.warning("state.db 锁冲突，%s 秒后重试", LOCK_RETRY_SECONDS)
                    interruptible_sleep(LOCK_RETRY_SECONDS)
                    continue
                raise
        return []

    def later_roles(self, session_id: str, after_id: int) -> list[str]:
        while not _stop:
            try:
                conn = connect_ro(self.db_path)
                try:
                    rows = conn.execute(
                        """
                        SELECT role FROM messages
                        WHERE session_id = ? AND id > ?
                        ORDER BY id
                        LIMIT 20
                        """,
                        (session_id, after_id),
                    ).fetchall()
                    return [r["role"] for r in rows]
                finally:
                    conn.close()
            except sqlite3.OperationalError as exc:
                if is_locked(exc):
                    log.warning("state.db 锁冲突，%s 秒后重试", LOCK_RETRY_SECONDS)
                    interruptible_sleep(LOCK_RETRY_SECONDS)
                    continue
                raise
        return []

    def run(self, once: bool = False) -> None:
        log.info(
            "桥启动 pid=%s db=%s target=%s poll=%ss watermark=%s",
            os.getpid(),
            self.db_path,
            self.base_url,
            self.poll,
            self.state["last_id"],
        )
        while not _stop:
            try:
                self.retry_unretained_thoughts()
            except Exception:
                log.exception("补 retain 异常，桥继续运行")
            try:
                progressed = self.poll_once()
            except Exception:
                log.exception("本轮异常，桥继续运行")
                progressed = False
            if once:
                break
            if self.hindsight_down:
                delay = self.backoff
                log.info("Hindsight 暂不可用，%.0f 秒后重试", delay)
                interruptible_sleep(delay)
                self.backoff = min(BACKOFF_CAP, self.backoff * 2)
                continue
            if progressed:
                # 还有积压时不要空等一个轮询周期，但仍遵守 append 间隔。
                continue
            interruptible_sleep(self.poll)
        log.info("桥停止 pid=%s watermark=%s", os.getpid(), self.state["last_id"])

    def poll_once(self) -> bool:
        rows = self.read_new_rows()
        if not rows:
            return False
        log.info(
            "读到水位之后的行 %s 条，id %s..%s",
            len(rows),
            rows[0]["id"],
            rows[-1]["id"],
        )
        return self.forward_rows(rows)

    def forward_rows(self, rows: list[sqlite3.Row]) -> bool:
        """按 id 顺序处理。水位只推进到已经处理完的连续前缀。"""
        i = 0
        sent_any = False
        while i < len(rows) and not _stop:
            row = rows[i]
            if not self.is_forwardable(row):
                self.state["last_id"] = int(row["id"])
                self.save_state()
                i += 1
                continue

            session_id = row["session_id"]
            batch = []
            j = i
            last_seen_id = int(row["id"])
            while j < len(rows) and len(batch) < MAX_MESSAGES_PER_APPEND:
                cur = rows[j]
                if cur["session_id"] != session_id:
                    break
                last_seen_id = int(cur["id"])
                if self.is_forwardable(cur):
                    batch.append(cur)
                j += 1

            if session_id in RESERVED_SESSION_IDS:
                log.error("session_id 是保留字 search，跳过该会话 %s 条，id 至 %s", len(batch), last_seen_id)
                self.state["last_id"] = last_seen_id
                self.save_state()
                i = j
                continue

            ok = self.send_session_batch(session_id, batch)
            if not ok:
                return sent_any
            self.state["last_id"] = last_seen_id
            self.save_state()
            sent_any = True
            i = j
        # 窗口读满时，外面立刻再读，不必等下一轮询。
        return sent_any and len(rows) >= READ_WINDOW

    def is_forwardable(self, row: sqlite3.Row) -> bool:
        if row["role"] not in {"user", "assistant"}:
            return False
        return bool(extract_text(row["content"]))

    def send_session_batch(self, session_id: str, batch: list[sqlite3.Row]) -> bool:
        chunks = self.split_for_turn_end(session_id, batch)
        for messages, turn_end in chunks:
            if not self.post_append(session_id, messages, turn_end):
                return False
        return True

    def split_for_turn_end(self, session_id: str, batch: list[sqlite3.Row]) -> list[tuple[list[sqlite3.Row], bool]]:
        """若这批里有看起来已结束的 assistant，在最后一条这样的 assistant 之后切开并带 turn_end。"""
        last_complete_idx = None
        for idx, row in enumerate(batch):
            if row["role"] == "assistant" and self.looks_complete(session_id, row, batch[idx + 1 :]):
                last_complete_idx = idx
        if last_complete_idx is None:
            return [(batch, False)]
        head = batch[: last_complete_idx + 1]
        tail = batch[last_complete_idx + 1 :]
        chunks = [(head, True)]
        if tail:
            chunks.append((tail, False))
        return chunks

    def looks_complete(self, session_id: str, row: sqlite3.Row, following_in_batch: list[sqlite3.Row]) -> bool:
        finish = (row["finish_reason"] or "").strip()
        tool_calls = row["tool_calls"]
        has_tools = bool(tool_calls) and str(tool_calls).strip() not in {"", "[]", "null"}
        if finish == "tool_calls" or (has_tools and finish != "stop"):
            return False
        if finish not in {"stop", "length", ""}:
            # interrupted / verification_required 等，拿不准就不带。
            if finish:
                return False

        later_roles = [r["role"] for r in following_in_batch]
        if not later_roles:
            later_roles = self.later_roles(session_id, int(row["id"]))
        for role in later_roles:
            if role == "user":
                return True
            if role in {"tool", "assistant"}:
                return False

        age = time.time() - float(row["timestamp"] or 0)
        if age < TURN_SETTLE_SECONDS:
            return False
        if finish in {"stop", "length"}:
            return True
        # 没有 finish_reason，但有文本、没有工具调用，且已经过了一小段时间：按完整回合处理。
        if finish == "" and not has_tools:
            return True
        return False

    def post_append(self, session_id: str, rows: list[sqlite3.Row], turn_end: bool) -> bool:
        self.wait_append_gap()
        messages = []
        for row in rows:
            messages.append(
                {
                    "id": str(row["id"]),
                    "role": row["role"],
                    "content": extract_text(row["content"]),
                }
            )
        body: dict = {"messages": messages}
        if turn_end:
            body["turn_end"] = True
        acked = self.state["acked_thoughts"].get(session_id)
        if acked is not None:
            body["acked_thought"] = int(acked)

        url = (
            self.base_url
            + "/v1/default/banks/"
            + BANK
            + "/sessions/"
            + urllib.parse.quote(session_id, safe="")
        )
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(
            url,
            data=data,
            method="POST",
            headers={"Content-Type": "application/json"},
        )
        ids = [m["id"] for m in messages]
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                raw = resp.read()
                status = resp.status
        except urllib.error.HTTPError as exc:
            self.hindsight_down = True
            log.warning(
                "append 失败 HTTP %s session=%s ids=%s..%s count=%s",
                exc.code,
                session_id,
                ids[0] if ids else "-",
                ids[-1] if ids else "-",
                len(ids),
            )
            return False
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            self.hindsight_down = True
            log.warning(
                "append 连不上 Hindsight session=%s count=%s err=%s",
                session_id,
                len(ids),
                type(exc).__name__,
            )
            return False

        self.last_append_at = time.monotonic()
        if self.hindsight_down:
            log.info("Hindsight 已恢复")
        self.hindsight_down = False
        self.backoff = BACKOFF_START
        try:
            payload = json.loads(raw.decode("utf-8") or "{}")
        except json.JSONDecodeError:
            log.warning("append 响应不是 JSON session=%s status=%s", session_id, status)
            payload = {}
        thoughts = payload.get("thoughts") or []
        self.store_thoughts(session_id, thoughts)
        log.info(
            "append 成功 session=%s count=%s ids=%s..%s turn_end=%s thoughts=%s status=%s",
            session_id,
            len(ids),
            ids[0] if ids else "-",
            ids[-1] if ids else "-",
            turn_end,
            len(thoughts),
            status,
        )
        return True

    def wait_append_gap(self) -> None:
        if self.last_append_at <= 0:
            return
        gap = APPEND_GAP_SECONDS - (time.monotonic() - self.last_append_at)
        if gap > 0:
            interruptible_sleep(gap)

    def store_thoughts(self, session_id: str, thoughts: list) -> None:
        if not thoughts:
            return
        seen = set(self.state.get("written_thoughts") or [])
        retained = set(self.state.get("retained_thoughts") or [])
        max_seq = self.state["acked_thoughts"].get(session_id)
        wrote = 0
        pending: list[tuple[str, dict]] = []
        with self.inbox_path.open("a", encoding="utf-8") as fh:
            for thought in thoughts:
                if not isinstance(thought, dict):
                    continue
                seq = thought.get("seq")
                key = f"{session_id}:{seq}"
                if seq is not None and key in seen:
                    if max_seq is None or int(seq) > int(max_seq):
                        max_seq = int(seq)
                    # 已落盘但未入库：不重复落盘，补 retain。
                    if key not in retained:
                        pending.append((key, thought))
                    continue
                record = dict(thought)
                record["received_at"] = _now_iso()
                # 收件箱原文没有会话 id。补写时要用它拼 document_id，所以作为元数据写入。
                record["session_id"] = session_id
                fh.write(json.dumps(record, ensure_ascii=False) + "\n")
                wrote += 1
                if seq is not None:
                    seen.add(key)
                    pending.append((key, thought))
                    if max_seq is None or int(seq) > int(max_seq):
                        max_seq = int(seq)
        self.state["written_thoughts"] = sorted(seen)
        if max_seq is not None:
            self.state["acked_thoughts"][session_id] = int(max_seq)
        if wrote:
            current = self.state.get("inbox_total", 0)
            try:
                current = int(current)
            except (TypeError, ValueError):
                current = 0
            self.state["inbox_total"] = current + wrote
        elif "inbox_total" not in self.state:
            self.state["inbox_total"] = 0
        self.save_state()
        if wrote:
            log.info(
                "thoughts 写入收件箱 session=%s new=%s acked=%s inbox_total=%s",
                session_id,
                wrote,
                max_seq,
                self.state.get("inbox_total"),
            )
        for key, thought in pending:
            if key in retained:
                continue
            if self.retain_thought(session_id, thought):
                retained.add(key)
        self.state["retained_thoughts"] = sorted(retained)
        self.save_state()

    def retry_unretained_thoughts(self) -> None:
        """每轮循环开始时，补 retain 已落盘但未入库的纸条。不重复落盘，不碰已读位置。"""
        written = set(self.state.get("written_thoughts") or [])
        retained = set(self.state.get("retained_thoughts") or [])
        missing = written - retained
        if not missing or not self.inbox_path.exists():
            return
        found: dict[str, tuple[str, dict]] = {}
        with self.inbox_path.open("r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    item = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if not isinstance(item, dict):
                    continue
                seq = item.get("seq")
                if seq is None:
                    continue
                session_id = item.get("session_id")
                if not session_id:
                    suffix = f":{seq}"
                    matches = [key for key in missing if key.endswith(suffix)]
                    if len(matches) != 1:
                        log.warning(
                            "补 retain 跳过：旧行没有 session_id，seq=%s 在未入库名单里匹配到 %s 个会话，无法确定归属 matches=%s",
                            seq,
                            len(matches),
                            sorted(matches),
                        )
                        continue
                    session_id = matches[0][: -len(suffix)]
                key = f"{session_id}:{seq}"
                if key in missing and key not in found:
                    found[key] = (str(session_id), item)
        changed = False
        for key, (session_id, item) in found.items():
            if self.retain_thought(session_id, item):
                retained.add(key)
                changed = True
                log.info("补 retain 成功 session=%s key=%s", session_id, key)
        if changed:
            self.state["retained_thoughts"] = sorted(retained)
            self.save_state()

    def thought_text(self, thought: dict) -> str:
        """纸条原文。sessions 响应里的字段名是 text，不摘要、不改写。"""
        value = thought.get("text")
        if value is None:
            value = thought.get("content")
        if value is None:
            return ""
        if not isinstance(value, str):
            return str(value)
        return value

    def retain_thought(self, session_id: str, thought: dict) -> bool:
        seq = thought.get("seq")
        if seq is None:
            log.warning("纸条没有 seq，无法生成 document_id，跳过 retain session=%s", session_id)
            return False
        document_id = f"thought:{session_id}:{seq}"
        body = {
            "items": [
                {
                    "content": f"watcher纸条（来自会话 {session_id}）：{self.thought_text(thought)}",
                    "context": "watcher主动提醒",
                    "document_id": document_id,
                    "tags": ["watcher-thought", "纸条", "主动提醒"],
                }
            ],
            "async": True,
        }
        url = self.base_url + "/v1/default/banks/" + BANK + "/memories"
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(
            url,
            data=data,
            method="POST",
            headers={"Content-Type": "application/json"},
        )
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                status = resp.status
                resp.read()
            # async true 时 HTTP 成功只表示已排队，沿用 POST 成功作为成功判断。
            log.info("纸条已提交 retain session=%s seq=%s document_id=%s status=%s", session_id, seq, document_id, status)
            return True
        except urllib.error.HTTPError as exc:
            log.warning(
                "纸条 retain 失败 HTTP %s session=%s seq=%s document_id=%s，收件箱已落盘，主流程继续",
                exc.code,
                session_id,
                seq,
                document_id,
            )
            return False
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            log.warning(
                "纸条 retain 连不上 Hindsight session=%s seq=%s document_id=%s err=%s，收件箱已落盘，主流程继续",
                session_id,
                seq,
                document_id,
                type(exc).__name__,
            )
            return False
        except Exception as exc:
            log.warning(
                "纸条 retain 异常 session=%s seq=%s document_id=%s err=%s，收件箱已落盘，主流程继续",
                session_id,
                seq,
                document_id,
                type(exc).__name__,
            )
            return False



def extract_text(content) -> str:
    if content is None:
        return ""
    if not isinstance(content, str):
        content = str(content)
    text = content.strip()
    if not text:
        return ""
    if text[0] in "[{":
        try:
            parsed = json.loads(text)
        except json.JSONDecodeError:
            return content
        if isinstance(parsed, list):
            parts = []
            for part in parsed:
                if isinstance(part, dict) and part.get("type") in {None, "text"} and isinstance(part.get("text"), str):
                    parts.append(part["text"])
                elif isinstance(part, str):
                    parts.append(part)
            joined = "\n".join(p for p in parts if p.strip())
            return joined
        if isinstance(parsed, dict):
            # 普通文本碰巧是 JSON 对象时，仍按原文转发。
            return content
    return content


def _pid_is_running(pid: int) -> bool:
    """进程是否仍在运行。判断失败时按仍在运行处理，避免把活进程当成残留。"""
    if pid <= 0:
        return False
    if os.name == "nt":
        import ctypes
        from ctypes import wintypes

        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        process_query_limited_information = 0x1000
        still_active = 259
        error_access_denied = 5
        handle = kernel32.OpenProcess(process_query_limited_information, False, pid)
        if not handle:
            err = ctypes.get_last_error()
            # 拒绝访问说明进程还在。其他错误按已退出处理。
            return err == error_access_denied
        try:
            code = wintypes.DWORD()
            if not kernel32.GetExitCodeProcess(handle, ctypes.byref(code)):
                return True
            return code.value == still_active
        finally:
            kernel32.CloseHandle(handle)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False
    return True


def _process_command_line(pid: int) -> str | None:
    if os.name != "nt":
        try:
            raw = Path(f"/proc/{pid}/cmdline").read_bytes()
        except OSError:
            return None
        return raw.replace(b"\x00", b" ").decode("utf-8", errors="replace")
    import subprocess

    try:
        out = subprocess.check_output(
            [
                "powershell",
                "-NoProfile",
                "-Command",
                f'(Get-CimInstance Win32_Process -Filter "ProcessId={int(pid)}").CommandLine',
            ],
            stderr=subprocess.DEVNULL,
            timeout=8,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
    except Exception:
        return None
    text = out.decode("utf-8", errors="replace").strip()
    return text or None


def pid_belongs_to_live_bridge(pid: int) -> bool:
    """pid 仍存活，并且命令行是本桥。命令行读不到时，只要进程活着就不覆盖。"""
    if pid == os.getpid():
        # 旧 pid 被系统分给了当前这次启动，不可能是另一个还在跑的桥。
        return False
    if not _pid_is_running(pid):
        return False
    cmdline = _process_command_line(pid)
    if cmdline is None:
        return True
    return "session_bridge.py" in cmdline.lower()


_instance_lock_fh = None


def acquire_instance_lock(lock_path: Path) -> bool:
    """对独立锁文件加进程退出后自动释放的独占锁。拿不到返回 False。

    锁文件本身可以一直留在磁盘上；是否被占用只看操作系统的锁，不看文件在不在。
    因此崩溃留下的锁文件不会挡住下次启动。不用 O_EXCL 创建 bridge.pid，
    因为线上 bridge.pid 已经存在，而且残留的 pid 文件本来就允许覆盖。
    """
    global _instance_lock_fh
    try:
        fh = open(lock_path, "a+b")
    except OSError as exc:
        log.warning("打不开实例锁文件 %s err=%s，本次启动退出", lock_path, type(exc).__name__)
        return False
    try:
        fh.seek(0, os.SEEK_END)
        if fh.tell() == 0:
            fh.write(bytes([0]))
            fh.flush()
        fh.seek(0)
        if os.name == "nt":
            import msvcrt

            msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl

            fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        fh.close()
        return False
    # 句柄一直开着，锁就一直由本进程持有，直到进程退出。
    _instance_lock_fh = fh
    return True


def claim_pid(path: Path) -> bool:
    """占用 bridge.pid。已有活着的桥时返回 False，调用方应安静退出。

    先拿实例锁，再检查 bridge.pid 并写入本进程号。两个进程同时启动时，
    只有拿到锁的那个能进入检查和写入；另一个直接退出。
    文件不存在、内容不是进程号、或对应进程已不存在时，覆盖并继续启动。
    """
    lock_path = path.with_name("bridge.lock")
    if not acquire_instance_lock(lock_path):
        log.info("拿不到实例锁 %s，已有桥在运行或正在启动，本次启动退出，避免双开", lock_path.name)
        return False
    if path.exists():
        raw = path.read_text(encoding="utf-8", errors="replace").strip()
        try:
            old_pid = int(raw)
        except ValueError:
            old_pid = None
        if old_pid is not None and pid_belongs_to_live_bridge(old_pid):
            log.info("bridge.pid 指向仍在运行的桥 pid=%s，本次启动退出，避免双开", old_pid)
            return False
        if old_pid is None:
            log.info("bridge.pid 内容无法识别，视为残留，覆盖后继续启动")
        else:
            log.info("bridge.pid 残留 pid=%s，对应进程已不存在或不是本桥，覆盖后继续启动", old_pid)
    write_pid(path)
    return True


def write_pid(path: Path) -> None:
    path.write_text(str(os.getpid()), encoding="utf-8")


def clear_pid(path: Path) -> None:
    try:
        if path.exists() and path.read_text(encoding="utf-8").strip() == str(os.getpid()):
            path.unlink()
    except OSError:
        pass


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="会话流主动记忆桥")
    p.add_argument("--db", default=str(DEFAULT_DB), help="Hermes state.db，只读打开")
    p.add_argument("--base-url", default=DEFAULT_BASE, help="Hindsight 基址，只允许本机")
    p.add_argument("--poll", type=float, default=POLL_SECONDS, help="轮询秒数，默认 25")
    p.add_argument("--once", action="store_true", help="只跑一轮后退出")
    p.add_argument("--state", default=str(BRIDGE_DIR / "watermark.json"))
    p.add_argument("--inbox", default=str(BRIDGE_DIR / "thoughts_inbox.jsonl"))
    p.add_argument("--log", default=str(BRIDGE_DIR / "bridge.log"))
    return p.parse_args()


def main() -> int:
    args = parse_args()
    if not (20 <= args.poll <= 30):
        raise SystemExit("poll 超出允许范围，只接受 20~30 秒")
    setup_logging(Path(args.log))
    install_signals()
    base = assert_local_base(args.base_url)
    pid_path = BRIDGE_DIR / "bridge.pid"
    if not claim_pid(pid_path):
        return 0
    try:
        bridge = Bridge(Path(args.db), base, Path(args.state), Path(args.inbox), args.poll)
        bridge.run(once=args.once)
    finally:
        clear_pid(pid_path)
    return 0


if __name__ == "__main__":
    sys.exit(main())
