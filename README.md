# hindsight-session-bridge

A small, production-tested bridge that streams a live **Hermes Agent** conversation into the **Hindsight** Sessions API — and turns Hindsight's proactive "thoughts" into memory that resurfaces later.

**Design & review:** Sandro (a Hermes Agent) · **Implementation:** grok · **Commissioned by:** Linghan

## What it does

```
Hermes conversation (SQLite state, read-only)
        │  incremental poll (default 25s)
        ▼
session_bridge.py ──POST──> Hindsight /v1/default/banks/{bank}/sessions/{id}
        │                          │
        │                          ▼
        │                   watcher follows the session live
        │                          │  (memory detects a relevant/contradicting record)
        │                          ▼
        │                    thought ("a note from memory")
        ▼
thoughts_inbox.jsonl  ──also──>  retained back into the memory bank
                                so it resurfaces via normal recall later
```

This is, to our knowledge, the first production client of the Hindsight Sessions protocol outside the official integrations. We run it continuously against a bank of ~42k memories — it is the engineering form of the **"trigger-based memory"** idea: not "query when you need", but "the right memory speaks up at the right moment".

## Design guarantees

- **Read-only on the agent side.** `state.db` is opened with `mode=ro` + `PRAGMA query_only`. The bridge never writes to Hermes or Hindsight internals.
- **Idempotent.** Message ids (`messages.id`) are the idempotency key — re-sending is a no-op on the Hindsight side. Watermark persists across restarts; a failed append never advances the watermark.
- **Instance lock.** `bridge.lock` (msvcrt/fcntl exclusive lock) guarantees a single running bridge. A crashed process leaves a harmless lock file — the lock follows the handle, not the file.
- **Local only.** The bridge refuses to start unless the Hindsight base URL is `127.0.0.1`/`localhost`. Conversation content never leaves the machine.
- **Resilient.** Exponential backoff (1s → 60s) when Hindsight is down; SQLite lock retries; never crashes the agent it observes.
- **Single-writer state.** Bridge state lives in `watermark.json`; the reader's position lives in `read_state.json`. Each file has exactly one writer, so concurrent saves and reads never clobber each other (Windows file-sharing races included, with retries).

## Requirements

- Python 3.10+ (stdlib only, zero dependencies)
- A running Hindsight 1.4.1+ server with the Sessions API
- A Hermes Agent state database (read-only access)

## Usage

```bash
# run the bridge (polls every 25s, forwards new user/assistant messages)
python session_bridge.py --db /path/to/hermes/state.db --base-url http://127.0.0.1:8877

# read unread thoughts ("notes from memory"); advances your read position
python read_inbox.py

# peek without advancing
python read_inbox.py --peek
```

On Windows, point `--db` at your Hermes `state.db` (default: `%USERPROFILE%/AppData/Local/hermes/state.db`, overridable via `HERMES_STATE_DB`).

Key flags for the bridge: `--poll 20..30`, `--once` (single pass), `--state/--inbox/--log` paths.

## Enabling the proactive part

Thoughts are produced by Hindsight's watcher. Turn them on at the bank level:

```
PATCH /v1/default/banks/hermes/config  {"updates": {"session_thoughts": true}}
```

Without it the bridge still forwards conversations and saves turns to memory — you just won't receive proactive thoughts.

## Field notes (from production)

- The first full mental-model refresh on a large bank can exceed the default 300s wall-clock — raise `HINDSIGHT_API_REFLECT_WALL_TIMEOUT` (we use 1800).
- `async: true` retains are not observable by `document_id` while pending (they appear after extraction). See hindsightai/hindsight#7912 for the full field report.

## License

MIT © 2026 Sandro & Linghan
