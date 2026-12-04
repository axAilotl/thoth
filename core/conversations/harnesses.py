"""Incremental local agent harness connectors and watermark scanner.

Supported on-device harnesses:
- `claude_code`: `~/.claude/projects/**/*.jsonl`
- `codex`: `~/.codex/sessions/**/*.jsonl`
- `omp`: `~/.omp/agent/sessions/**/*.jsonl`
- `pi`: `~/.pi/agent/sessions/**/*.jsonl`
- `gemini`: `~/.gemini/antigravity-cli/` (`conversation_summaries.db`, `history.jsonl`, `brain/`)
- `opencode`: `~/.local/share/opencode/opencode.db`
- `cursor`: `~/.config/Cursor/User/globalStorage/state.vscdb` and `~/.cursor/`

Strips bulk tool outputs (stdout, file dumps, diffs, base64 blobs) while keeping
user prompts, assistant prose/decisions, thinking summaries, and compact facet
metadata (`workspace`, `git_branch`, `model`, `files_touched`, `tool_names`).
"""

from __future__ import annotations

from contextlib import closing
from dataclasses import dataclass, field
import hashlib
import json
import logging
import os
from pathlib import Path
import re
import shlex
import sqlite3
from typing import Any, Iterable, Mapping
from urllib.parse import unquote, urlparse

from .models import (
    SOURCE_CATEGORY_LOCAL_HARNESS,
    NormalizedConversation,
    NormalizedTurn,
    to_ccf_timestamp,
)
from .store import ConversationStore

logger = logging.getLogger(__name__)

DEFAULT_HARNESS_ROOTS: dict[str, tuple[str, ...]] = {
    "claude_code": ("~/.claude/projects",),
    "codex": ("~/.codex/sessions",),
    "omp": ("~/.omp/agent/sessions",),
    "pi": ("~/.pi/agent/sessions",),
    "gemini": ("~/.gemini/antigravity-cli",),
    "opencode": ("~/.local/share/opencode", "~/.opencode"),
    "cursor": ("~/.config/Cursor/User/globalStorage", "~/.cursor"),
}

SUPPORTED_HARNESSES = tuple(DEFAULT_HARNESS_ROOTS.keys())

_SYSTEM_REMINDER_RE = re.compile(
    r"<system-reminder>[\s\S]*?</system-reminder>", re.IGNORECASE
)
_SUBAGENT_RE = re.compile(r"/([^/]+)/subagents/agent-[^/]+\.jsonl$")
_FILE_KEYS = (
    "file_path",
    "path",
    "target_file",
    "filePath",
    "filename",
    "notebook_path",
)


def _strip_system_reminders(text: str) -> str:
    if not text:
        return ""
    return _SYSTEM_REMINDER_RE.sub("", str(text)).strip()


def _extract_file_paths_from_tool_input(
    tool_input: Any,
    files_out: dict[str, None],
) -> dict[str, Any]:
    compact: dict[str, Any] = {}
    if isinstance(tool_input, str):
        try:
            parsed = json.loads(tool_input)
            if isinstance(parsed, Mapping):
                tool_input = parsed
        except Exception:
            pass
    if not isinstance(tool_input, Mapping):
        return compact
    for key in _FILE_KEYS:
        val = tool_input.get(key)
        if isinstance(val, str) and val.strip():
            clean_p = val.strip().split(":")[0]
            files_out[clean_p[:240]] = None
            compact["path"] = clean_p[:240]
            break
    for key in ("command", "query", "pattern", "url"):
        val = tool_input.get(key)
        if isinstance(val, str) and val.strip():
            compact[key] = val.strip()[:160]
    return compact


def _derive_title_from_turns(
    turns: list[NormalizedTurn],
    fallback: str,
) -> str:
    for turn in turns:
        if turn.role == "user" and turn.text.strip():
            for line in turn.text.splitlines():
                cleaned = line.strip().lstrip("#*- >").strip()
                if cleaned and not cleaned.startswith("<"):
                    return cleaned[:120]
    return fallback[:120]


@dataclass(frozen=True)
class HarnessScanReport:
    """Summary of one local agent harness scan run."""

    harnesses_scanned: tuple[str, ...]
    files_discovered: int = 0
    files_reused_via_watermark: int = 0
    inserted_count: int = 0
    updated_count: int = 0
    reused_count: int = 0
    skipped_empty_count: int = 0
    errors: tuple[dict[str, str], ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "harnesses_scanned": list(self.harnesses_scanned),
            "files_discovered": self.files_discovered,
            "files_reused_via_watermark": self.files_reused_via_watermark,
            "inserted_count": self.inserted_count,
            "updated_count": self.updated_count,
            "reused_count": self.reused_count,
            "skipped_empty_count": self.skipped_empty_count,
            "errors": [dict(e) for e in self.errors],
        }


# ----------------------------------------------------------------------
# 1. Claude Code JSONL Parser (`~/.claude/projects/**/*.jsonl`)
# ----------------------------------------------------------------------
def parse_claude_code_session_file(path: Path) -> NormalizedConversation | None:
    stat = path.stat()
    session_id = path.stem
    parent_session_id: str | None = None
    sub_match = _SUBAGENT_RE.search(path.as_posix())
    if sub_match:
        parent_session_id = f"claude_code:{sub_match.group(1)}"

    title = ""
    workspace = ""
    git_branch = ""
    model = ""
    turns: list[NormalizedTurn] = []
    files_touched: dict[str, None] = {}
    tool_names: dict[str, None] = {}
    timestamps: list[str] = []

    with path.open("r", encoding="utf-8", errors="replace") as handle:
        for raw_line in handle:
            line = raw_line.strip()
            if not line:
                continue
            try:
                obj = json.loads(line)
            except Exception:
                continue
            if not isinstance(obj, Mapping):
                continue

            if not session_id and obj.get("sessionId"):
                session_id = str(obj["sessionId"])
            if not workspace and isinstance(obj.get("cwd"), str) and obj["cwd"]:
                workspace = obj["cwd"]
            if (
                not git_branch
                and isinstance(obj.get("gitBranch"), str)
                and obj["gitBranch"]
            ):
                git_branch = obj["gitBranch"]

            entry_type = str(obj.get("type") or "")
            ts = to_ccf_timestamp(obj.get("timestamp"))
            if ts:
                timestamps.append(ts)

            if entry_type == "ai-title" and obj.get("aiTitle"):
                title = str(obj["aiTitle"]).strip()
                continue

            if entry_type not in {"user", "assistant"}:
                continue

            msg = obj.get("message")
            if not isinstance(msg, Mapping):
                continue
            role = "user" if entry_type == "user" else "assistant"
            msg_model = str(msg.get("model") or "").strip()
            if msg_model and not msg_model.startswith("<"):
                model = msg_model

            content = msg.get("content")
            text_parts: list[str] = []
            thinking_parts: list[str] = []
            turn_tools: list[dict[str, Any]] = []

            if isinstance(content, str):
                cleaned = _strip_system_reminders(content)
                if cleaned:
                    text_parts.append(cleaned)
            elif isinstance(content, list):
                for block in content:
                    if isinstance(block, str):
                        cleaned = _strip_system_reminders(block)
                        if cleaned:
                            text_parts.append(cleaned)
                    elif isinstance(block, Mapping):
                        btype = str(block.get("type") or "")
                        if btype == "text":
                            cleaned = _strip_system_reminders(
                                str(block.get("text") or "")
                            )
                            if cleaned:
                                text_parts.append(cleaned)
                        elif btype == "thinking":
                            th = _strip_system_reminders(
                                str(block.get("thinking") or "")
                            )
                            if th:
                                thinking_parts.append(th[:400])
                        elif btype == "tool_use":
                            t_name = str(block.get("name") or "tool")
                            tool_names[t_name] = None
                            compact_in = _extract_file_paths_from_tool_input(
                                block.get("input"), files_touched
                            )
                            turn_tools.append({"name": t_name, **compact_in})
                        # Skip tool_result blocks (which live inside 'user' entries in Claude Code)

            text = "\n\n".join(p for p in text_parts if p).strip()
            thinking_summary = " | ".join(thinking_parts) if thinking_parts else None
            if not text and not thinking_summary and not turn_tools:
                continue

            turns.append(
                NormalizedTurn(
                    turn_index=len(turns),
                    role=role,
                    text=text,
                    timestamp=ts,
                    model=msg_model or None,
                    thinking_summary=thinking_summary,
                    tool_calls=tuple(turn_tools),
                    native_turn_id=str(obj.get("uuid") or "") or None,
                )
            )

    if not turns:
        return None
    resolved_title = title or _derive_title_from_turns(
        turns, f"Claude Code {session_id[:8]}"
    )
    started_at = timestamps[0] if timestamps else to_ccf_timestamp(stat.st_mtime)
    ended_at = timestamps[-1] if timestamps else to_ccf_timestamp(stat.st_mtime)
    tags = ["claude_code"]
    if parent_session_id:
        tags.append("subagent")

    return NormalizedConversation(
        native_id=session_id,
        source_app="claude_code",
        source_category=SOURCE_CATEGORY_LOCAL_HARNESS,
        title=resolved_title,
        model=model or None,
        workspace=workspace or None,
        git_branch=git_branch or None,
        parent_session_id=parent_session_id,
        started_at=started_at,
        ended_at=ended_at,
        updated_at=ended_at,
        turns=tuple(turns),
        files_touched=tuple(files_touched.keys()),
        tool_names=tuple(tool_names.keys()),
        tags=tuple(tags),
        raw_locator=path.resolve().as_uri(),
        raw_size_bytes=stat.st_size,
    )


# ----------------------------------------------------------------------
# 2. OpenAI Codex CLI JSONL Parser (`~/.codex/sessions/**/*.jsonl`)
# ----------------------------------------------------------------------
def parse_codex_session_file(path: Path) -> NormalizedConversation | None:
    stat = path.stat()
    session_id = path.stem
    workspace = ""
    model = ""
    turns: list[NormalizedTurn] = []
    files_touched: dict[str, None] = {}
    tool_names: dict[str, None] = {}
    timestamps: list[str] = []

    with path.open("r", encoding="utf-8", errors="replace") as handle:
        for raw_line in handle:
            line = raw_line.strip()
            if not line:
                continue
            try:
                obj = json.loads(line)
            except Exception:
                continue
            if not isinstance(obj, Mapping):
                continue

            ts = to_ccf_timestamp(obj.get("timestamp"))
            if ts:
                timestamps.append(ts)
            entry_type = str(obj.get("type") or "")
            payload = (
                obj.get("payload")
                if isinstance(obj.get("payload"), Mapping)
                else {}
            )

            if entry_type == "session_meta":
                sid = str(
                    payload.get("session_id") or payload.get("id") or ""
                ).strip()
                if sid:
                    session_id = sid
                if isinstance(payload.get("cwd"), str) and payload["cwd"]:
                    workspace = payload["cwd"]
                if isinstance(payload.get("model"), str) and payload["model"]:
                    model = payload["model"]
                continue

            if entry_type == "turn_context":
                if (
                    not workspace
                    and isinstance(payload.get("cwd"), str)
                    and payload["cwd"]
                ):
                    workspace = payload["cwd"]
                if (
                    not model
                    and isinstance(payload.get("model"), str)
                    and payload["model"]
                ):
                    model = payload["model"]
                continue

            if entry_type != "response_item":
                continue

            ptype = str(payload.get("type") or "")
            if ptype in {"custom_tool_call", "function_call"}:
                t_name = str(payload.get("name") or "tool")
                tool_names[t_name] = None
                _extract_file_paths_from_tool_input(
                    payload.get("input") or payload.get("arguments"),
                    files_touched,
                )
                continue

            if ptype != "message":
                continue

            role_raw = str(payload.get("role") or "").strip().lower()
            # Skip 'developer' / 'system' instructions in Codex
            if role_raw not in {"user", "assistant"}:
                continue

            content = payload.get("content")
            text_parts: list[str] = []
            if isinstance(content, list):
                for block in content:
                    if isinstance(block, Mapping):
                        btype = str(block.get("type") or "")
                        if btype in {"input_text", "output_text", "text"}:
                            cleaned = _strip_system_reminders(
                                str(block.get("text") or "")
                            )
                            if cleaned:
                                text_parts.append(cleaned)
            elif isinstance(content, str):
                cleaned = _strip_system_reminders(content)
                if cleaned:
                    text_parts.append(cleaned)

            text = "\n\n".join(p for p in text_parts if p).strip()
            if not text:
                continue

            turns.append(
                NormalizedTurn(
                    turn_index=len(turns),
                    role=role_raw,
                    text=text,
                    timestamp=ts,
                    model=model or None if role_raw == "assistant" else None,
                    native_turn_id=str(payload.get("id") or "") or None,
                )
            )

    if not turns:
        return None
    title = _derive_title_from_turns(turns, f"Codex {session_id[:8]}")
    started_at = timestamps[0] if timestamps else to_ccf_timestamp(stat.st_mtime)
    ended_at = timestamps[-1] if timestamps else to_ccf_timestamp(stat.st_mtime)

    return NormalizedConversation(
        native_id=session_id,
        source_app="codex",
        source_category=SOURCE_CATEGORY_LOCAL_HARNESS,
        title=title,
        model=model or None,
        workspace=workspace or None,
        started_at=started_at,
        ended_at=ended_at,
        updated_at=ended_at,
        turns=tuple(turns),
        files_touched=tuple(files_touched.keys()),
        tool_names=tuple(tool_names.keys()),
        tags=("codex",),
        raw_locator=path.resolve().as_uri(),
        raw_size_bytes=stat.st_size,
    )


# ----------------------------------------------------------------------
# 3. OMP & Pi JSONL Parser (`~/.omp/agent/sessions`, `~/.pi/agent/sessions`)
# ----------------------------------------------------------------------
def parse_omp_or_pi_session_file(
    path: Path,
    *,
    source_app: str = "omp",
) -> NormalizedConversation | None:
    stat = path.stat()
    session_id = path.stem
    title = ""
    workspace = ""
    model = ""
    turns: list[NormalizedTurn] = []
    files_touched: dict[str, None] = {}
    tool_names: dict[str, None] = {}
    timestamps: list[str] = []

    with path.open("r", encoding="utf-8", errors="replace") as handle:
        for raw_line in handle:
            line = raw_line.strip()
            if not line:
                continue
            try:
                obj = json.loads(line)
            except Exception:
                continue
            if not isinstance(obj, Mapping):
                continue

            entry_type = str(obj.get("type") or "")
            ts = to_ccf_timestamp(obj.get("timestamp") or obj.get("updatedAt"))
            if ts:
                timestamps.append(ts)

            if entry_type == "session":
                if obj.get("id"):
                    session_id = str(obj["id"])
                if isinstance(obj.get("cwd"), str) and obj["cwd"]:
                    workspace = obj["cwd"]
                continue

            if entry_type in {"title", "title_change"} and obj.get("title"):
                title = str(obj["title"]).strip()
                continue

            if entry_type == "model_change":
                m = str(obj.get("model") or obj.get("modelId") or "").strip()
                if m:
                    model = m
                continue

            if entry_type != "message":
                continue

            msg = obj.get("message")
            if not isinstance(msg, Mapping):
                continue
            role_raw = str(msg.get("role") or "").strip()
            if role_raw not in {"user", "assistant"}:
                # Skip toolResult entries
                continue

            msg_model = str(msg.get("model") or model or "").strip()
            if msg_model:
                model = msg_model

            content = msg.get("content")
            text_parts: list[str] = []
            thinking_parts: list[str] = []
            turn_tools: list[dict[str, Any]] = []

            if isinstance(content, str):
                cleaned = _strip_system_reminders(content)
                if cleaned:
                    text_parts.append(cleaned)
            elif isinstance(content, list):
                for block in content:
                    if isinstance(block, Mapping):
                        btype = str(block.get("type") or "")
                        if btype == "text":
                            cleaned = _strip_system_reminders(
                                str(block.get("text") or "")
                            )
                            if cleaned:
                                text_parts.append(cleaned)
                        elif btype == "thinking":
                            th = _strip_system_reminders(
                                str(block.get("thinking") or "")
                            )
                            if th:
                                thinking_parts.append(th[:400])
                        elif btype in {"toolCall", "tool_use"}:
                            t_name = str(block.get("name") or "tool")
                            tool_names[t_name] = None
                            compact_in = _extract_file_paths_from_tool_input(
                                block.get("arguments") or block.get("input"),
                                files_touched,
                            )
                            turn_tools.append({"name": t_name, **compact_in})

            text = "\n\n".join(p for p in text_parts if p).strip()
            thinking_summary = " | ".join(thinking_parts) if thinking_parts else None
            if not text and not thinking_summary and not turn_tools:
                continue

            msg_ts = to_ccf_timestamp(msg.get("timestamp")) or ts
            turns.append(
                NormalizedTurn(
                    turn_index=len(turns),
                    role=role_raw,
                    text=text,
                    timestamp=msg_ts,
                    model=msg_model or None if role_raw == "assistant" else None,
                    thinking_summary=thinking_summary,
                    tool_calls=tuple(turn_tools),
                    native_turn_id=str(obj.get("id") or "") or None,
                )
            )

    if not turns:
        return None
    resolved_title = title or _derive_title_from_turns(
        turns, f"{source_app.upper()} {session_id[:8]}"
    )
    started_at = timestamps[0] if timestamps else to_ccf_timestamp(stat.st_mtime)
    ended_at = timestamps[-1] if timestamps else to_ccf_timestamp(stat.st_mtime)

    return NormalizedConversation(
        native_id=session_id,
        source_app=source_app,
        source_category=SOURCE_CATEGORY_LOCAL_HARNESS,
        title=resolved_title,
        model=model or None,
        workspace=workspace or None,
        started_at=started_at,
        ended_at=ended_at,
        updated_at=ended_at,
        turns=tuple(turns),
        files_touched=tuple(files_touched.keys()),
        tool_names=tuple(tool_names.keys()),
        tags=(source_app,),
        raw_locator=path.resolve().as_uri(),
        raw_size_bytes=stat.st_size,
    )


# ----------------------------------------------------------------------
# 4. Gemini / Antigravity Parser (`~/.gemini/antigravity-cli/`)
# ----------------------------------------------------------------------
def _uri_to_workspace_path(uri_or_list: Any) -> str:
    raw = str(uri_or_list or "").strip()
    if not raw:
        return ""
    if raw.startswith("["):
        try:
            arr = json.loads(raw)
            if isinstance(arr, list) and arr:
                raw = str(arr[0])
        except Exception:
            pass
    if raw.startswith("file://"):
        return unquote(urlparse(raw).path)
    return raw


def parse_gemini_antigravity_root(root_dir: Path) -> list[NormalizedConversation]:
    """Parse Antigravity CLI conversations from conversation_summaries.db + brain/ + history.jsonl."""
    conversations: list[NormalizedConversation] = []
    sum_db = root_dir / "conversation_summaries.db"
    brain_root = root_dir / "brain"
    hist_path = root_dir / "history.jsonl"

    history_by_conv: dict[str, list[dict[str, Any]]] = {}
    if hist_path.is_file():
        with hist_path.open("r", encoding="utf-8", errors="replace") as handle:
            for line in handle:
                if not line.strip():
                    continue
                try:
                    item = json.loads(line)
                except Exception:
                    continue
                cid = str(item.get("conversationId") or "").strip()
                if cid:
                    history_by_conv.setdefault(cid, []).append(item)

    if not sum_db.is_file():
        return conversations

    uri = f"{sum_db.resolve().as_uri()}?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=10.0)) as conn:
        conn.row_factory = sqlite3.Row
        rows = conn.execute(
            "SELECT * FROM conversation_summaries ORDER BY last_modified_time DESC"
        ).fetchall()

    for row in rows:
        cid = str(row["conversation_id"] or "").strip()
        if not cid:
            continue
        title = str(row["title"] or "").strip() or f"Gemini {cid[:8]}"
        preview = str(row["preview"] or "").strip()
        workspace = _uri_to_workspace_path(row["workspace_uris"])
        updated_at = to_ccf_timestamp(row["last_modified_time"])
        started_at = to_ccf_timestamp(row["last_user_input_time"]) or updated_at
        parent_id = str(row["parent_conversation_id"] or "").strip() or None

        turns: list[NormalizedTurn] = []
        if preview:
            turns.append(
                NormalizedTurn(
                    turn_index=len(turns),
                    role="user",
                    text=preview,
                    timestamp=started_at,
                )
            )
        for h_item in history_by_conv.get(cid, ()):
            disp = str(h_item.get("display") or "").strip()
            if disp and disp != preview:
                turns.append(
                    NormalizedTurn(
                        turn_index=len(turns),
                        role="user",
                        text=disp,
                        timestamp=to_ccf_timestamp(h_item.get("timestamp")),
                    )
                )
                if not workspace and h_item.get("workspace"):
                    workspace = str(h_item["workspace"])

        files_touched: list[str] = []
        conv_brain = brain_root / cid
        if conv_brain.is_dir():
            for md_file in sorted(conv_brain.glob("*.md")):
                if md_file.is_file() and not md_file.is_symlink():
                    try:
                        md_text = md_file.read_text(
                            encoding="utf-8", errors="replace"
                        ).strip()
                    except OSError:
                        continue
                    if md_text:
                        files_touched.append(md_file.name)
                        turns.append(
                            NormalizedTurn(
                                turn_index=len(turns),
                                role="assistant",
                                text=f"# {md_file.name}\n\n{md_text[:12000]}",
                                timestamp=to_ccf_timestamp(
                                    md_file.stat().st_mtime
                                )
                                or updated_at,
                            )
                        )
        # Ensure at least one assistant summary turn if brain had no markdown files
        if len(turns) == 1 and turns[0].role == "user":
            turns.append(
                NormalizedTurn(
                    turn_index=1,
                    role="assistant",
                    text=f"Session: {title} ({int(row['step_count'] or 0)} steps)",
                    timestamp=updated_at,
                )
            )
        if not turns:
            continue

        conversations.append(
            NormalizedConversation(
                native_id=cid,
                source_app="gemini",
                source_category=SOURCE_CATEGORY_LOCAL_HARNESS,
                title=title,
                model=str(row["agent_name"] or "gemini"),
                workspace=workspace or None,
                parent_session_id=f"gemini:{parent_id}" if parent_id else None,
                started_at=started_at,
                ended_at=updated_at,
                updated_at=updated_at,
                turns=tuple(turns),
                files_touched=tuple(files_touched),
                tags=("gemini", "antigravity"),
                raw_locator=sum_db.resolve().as_uri(),
                raw_size_bytes=sum_db.stat().st_size,
            )
        )
    return conversations


# ----------------------------------------------------------------------
# 5. OpenCode SQLite Parser (`~/.local/share/opencode/opencode.db`)
# ----------------------------------------------------------------------
def parse_opencode_db(db_path: Path) -> list[NormalizedConversation]:
    conversations: list[NormalizedConversation] = []
    if not db_path.is_file():
        return conversations
    uri = f"{db_path.resolve().as_uri()}?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=10.0)) as conn:
        conn.row_factory = sqlite3.Row
        tables = {
            r[0]
            for r in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        if "session" not in tables:
            return conversations
        sessions = conn.execute("SELECT * FROM session").fetchall()
        for s_row in sessions:
            sid = str(s_row["id"] or "").strip()
            if not sid:
                continue
            title = str(s_row["title"] or s_row["slug"] or f"OpenCode {sid[:8]}")
            workspace = str(s_row["directory"] or s_row["path"] or "")
            model = str(s_row["model"] or "")
            created_at = to_ccf_timestamp(s_row["time_created"])
            updated_at = to_ccf_timestamp(s_row["time_updated"]) or created_at

            turns: list[NormalizedTurn] = []
            if "message" in tables:
                m_rows = conn.execute(
                    "SELECT * FROM message WHERE session_id = ? ORDER BY time_created ASC",
                    (sid,),
                ).fetchall()
                for m_row in m_rows:
                    try:
                        m_data = json.loads(m_row["data"] or "{}")
                    except Exception:
                        m_data = {}
                    role = (
                        "user"
                        if str(m_data.get("role") or "").lower() == "user"
                        else "assistant"
                    )
                    text = str(m_data.get("content") or m_data.get("text") or "").strip()
                    if text:
                        turns.append(
                            NormalizedTurn(
                                turn_index=len(turns),
                                role=role,
                                text=text,
                                timestamp=to_ccf_timestamp(m_row["time_created"]),
                            )
                        )
            if not turns:
                continue
            conversations.append(
                NormalizedConversation(
                    native_id=sid,
                    source_app="opencode",
                    source_category=SOURCE_CATEGORY_LOCAL_HARNESS,
                    title=title,
                    model=model or None,
                    workspace=workspace or None,
                    started_at=created_at,
                    ended_at=updated_at,
                    updated_at=updated_at,
                    turns=tuple(turns),
                    tags=("opencode",),
                    raw_locator=db_path.resolve().as_uri(),
                )
            )
    return conversations


# ----------------------------------------------------------------------
# 6. Cursor Parser (`state.vscdb` / transcripts)
# ----------------------------------------------------------------------
def parse_cursor_vscdb(db_path: Path) -> list[NormalizedConversation]:
    conversations: list[NormalizedConversation] = []
    if not db_path.is_file():
        return conversations
    uri = f"{db_path.resolve().as_uri()}?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=10.0)) as conn:
        conn.row_factory = sqlite3.Row
        tables = {
            r[0]
            for r in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        if "cursorDiskKV" not in tables:
            return conversations
        rows = conn.execute(
            "SELECT key, value FROM cursorDiskKV WHERE key LIKE 'composerData:%'"
        ).fetchall()
        for row in rows:
            try:
                data = json.loads(row["value"] or "{}")
            except Exception:
                continue
            if not isinstance(data, Mapping):
                continue
            cid = str(data.get("composerId") or str(row["key"]).split(":", 1)[-1]).strip()
            chat_list = data.get("conversation")
            if not isinstance(chat_list, list) or not chat_list:
                continue
            turns: list[NormalizedTurn] = []
            for item in chat_list:
                if not isinstance(item, Mapping):
                    continue
                role = "user" if item.get("type") == 1 else "assistant"
                text = str(item.get("text") or "").strip()
                if text:
                    turns.append(
                        NormalizedTurn(
                            turn_index=len(turns),
                            role=role,
                            text=text,
                        )
                    )
            if not turns:
                continue
            title = str(data.get("name") or "").strip() or _derive_title_from_turns(
                turns, f"Cursor {cid[:8]}"
            )
            ts = to_ccf_timestamp(data.get("createdAt") or db_path.stat().st_mtime)
            conversations.append(
                NormalizedConversation(
                    native_id=cid,
                    source_app="cursor",
                    source_category=SOURCE_CATEGORY_LOCAL_HARNESS,
                    title=title,
                    started_at=ts,
                    ended_at=ts,
                    updated_at=ts,
                    turns=tuple(turns),
                    tags=("cursor",),
                    raw_locator=db_path.resolve().as_uri(),
                )
            )
    return conversations


# ----------------------------------------------------------------------
# Native Harness Resume Command Builder
# ----------------------------------------------------------------------
def build_resume_command(session: Mapping[str, Any]) -> str | None:
    """Return the native CLI command to resume a local harness session."""
    app = str(session.get("source_app") or "").strip()
    native_id = str(session.get("native_id") or "").strip()
    raw_locator = str(session.get("raw_locator") or "").strip()
    workspace = str(session.get("workspace") or "").strip()
    raw_path = unquote(urlparse(raw_locator).path) if raw_locator.startswith("file://") else raw_locator

    cd_prefix = f"cd {shlex.quote(workspace)} && " if workspace else ""
    if app == "claude_code":
        if "subagent" in (session.get("tags") or ()):
            return None
        return f"{cd_prefix}claude --resume {shlex.quote(native_id)}"
    if app == "codex":
        return f"{cd_prefix}codex resume {shlex.quote(native_id)}"
    if app == "omp" and raw_path:
        return f"{cd_prefix}omp --session {shlex.quote(raw_path)}"
    if app == "pi" and raw_path:
        return f"{cd_prefix}pi --session {shlex.quote(raw_path)}"
    if app == "opencode":
        return f"{cd_prefix}opencode --session {shlex.quote(native_id)}"
    return None


# ----------------------------------------------------------------------
# Incremental Local Harness Scanner
# ----------------------------------------------------------------------
class LocalAgentHarnessScanner:
    """Incrementally scan on-device coding agent session directories."""

    def __init__(
        self,
        store: ConversationStore | None = None,
        *,
        harness_roots: Mapping[str, Iterable[str | Path]] | None = None,
    ) -> None:
        self.store = store or ConversationStore()
        self.harness_roots: dict[str, tuple[Path, ...]] = {}
        source_map = harness_roots or DEFAULT_HARNESS_ROOTS
        for harness, roots in source_map.items():
            self.harness_roots[str(harness)] = tuple(
                Path(r).expanduser() for r in roots
            )

    def discover_status(self) -> list[dict[str, Any]]:
        """Report configured harnesses, root paths, and whether they exist on disk."""
        status_list: list[dict[str, Any]] = []
        for harness, roots in self.harness_roots.items():
            existing_roots = [str(r) for r in roots if r.exists()]
            status_list.append(
                {
                    "harness": harness,
                    "configured_roots": [str(r) for r in roots],
                    "existing_roots": existing_roots,
                    "available": bool(existing_roots),
                }
            )
        return status_list

    def scan(
        self,
        *,
        harnesses: Iterable[str] | None = None,
        limit_per_harness: int | None = None,
        force: bool = False,
    ) -> HarnessScanReport:
        selected = (
            tuple(h.strip() for h in harnesses if h and h.strip())
            if harnesses
            else tuple(self.harness_roots.keys())
        )
        files_discovered = 0
        watermarked_reused = 0
        inserted = 0
        updated = 0
        reused = 0
        skipped_empty = 0
        errors: list[dict[str, str]] = []

        for harness in selected:
            roots = self.harness_roots.get(harness, ())
            processed_for_harness = 0
            for root in roots:
                if not root.exists():
                    continue
                if harness in {"claude_code", "codex", "omp", "pi"}:
                    jsonl_files = sorted(
                        (p for p in root.rglob("*.jsonl") if p.is_file() and not p.is_symlink()),
                        key=lambda p: p.stat().st_mtime,
                        reverse=True,
                    )
                    for fpath in jsonl_files:
                        if (
                            limit_per_harness is not None
                            and processed_for_harness >= limit_per_harness
                        ):
                            break
                        files_discovered += 1
                        processed_for_harness += 1
                        try:
                            stat = fpath.stat()
                            wm = None if force else self.store.get_watermark(fpath)
                            if (
                                wm is not None
                                and wm.inode == stat.st_ino
                                and wm.size_bytes == stat.st_size
                                and wm.mtime_ns == stat.st_mtime_ns
                            ):
                                watermarked_reused += 1
                                continue

                            if harness == "claude_code":
                                conv = parse_claude_code_session_file(fpath)
                            elif harness == "codex":
                                conv = parse_codex_session_file(fpath)
                            else:
                                conv = parse_omp_or_pi_session_file(
                                    fpath, source_app=harness
                                )

                            if conv is None or not conv.turns:
                                skipped_empty += 1
                                self.store.upsert_watermark(
                                    source_path=fpath,
                                    source_app=harness,
                                    inode=stat.st_ino,
                                    size_bytes=stat.st_size,
                                    mtime_ns=stat.st_mtime_ns,
                                    byte_offset=stat.st_size,
                                    content_hash="empty",
                                    conversation_id="",
                                )
                                continue

                            res = self.store.upsert_conversation(conv)
                            if res.status == "inserted":
                                inserted += 1
                            elif res.status == "updated":
                                updated += 1
                            else:
                                reused += 1

                            self.store.upsert_watermark(
                                source_path=fpath,
                                source_app=harness,
                                inode=stat.st_ino,
                                size_bytes=stat.st_size,
                                mtime_ns=stat.st_mtime_ns,
                                byte_offset=stat.st_size,
                                content_hash=conv.resolved_content_hash,
                                conversation_id=res.conversation_id,
                            )
                        except Exception as exc:
                            errors.append(
                                {
                                    "harness": harness,
                                    "path": str(fpath),
                                    "error": f"{type(exc).__name__}: {exc}",
                                }
                            )

                elif harness == "gemini":
                    sum_db = root / "conversation_summaries.db"
                    if not sum_db.is_file():
                        continue
                    files_discovered += 1
                    try:
                        stat = sum_db.stat()
                        wm = None if force else self.store.get_watermark(sum_db)
                        if (
                            wm is not None
                            and wm.inode == stat.st_ino
                            and wm.size_bytes == stat.st_size
                            and wm.mtime_ns == stat.st_mtime_ns
                        ):
                            watermarked_reused += 1
                            continue
                        convs = parse_gemini_antigravity_root(root)
                        if limit_per_harness is not None:
                            convs = convs[:limit_per_harness]
                        for conv in convs:
                            res = self.store.upsert_conversation(conv)
                            if res.status == "inserted":
                                inserted += 1
                            elif res.status == "updated":
                                updated += 1
                            else:
                                reused += 1
                        self.store.upsert_watermark(
                            source_path=sum_db,
                            source_app="gemini",
                            inode=stat.st_ino,
                            size_bytes=stat.st_size,
                            mtime_ns=stat.st_mtime_ns,
                            byte_offset=stat.st_size,
                            content_hash=f"count:{len(convs)}",
                            conversation_id="gemini:batch",
                        )
                    except Exception as exc:
                        errors.append(
                            {
                                "harness": harness,
                                "path": str(sum_db),
                                "error": f"{type(exc).__name__}: {exc}",
                            }
                        )

                elif harness == "opencode":
                    db_file = root / "opencode.db"
                    if not db_file.is_file():
                        continue
                    files_discovered += 1
                    try:
                        stat = db_file.stat()
                        wm = None if force else self.store.get_watermark(db_file)
                        if (
                            wm is not None
                            and wm.inode == stat.st_ino
                            and wm.size_bytes == stat.st_size
                            and wm.mtime_ns == stat.st_mtime_ns
                        ):
                            watermarked_reused += 1
                            continue
                        convs = parse_opencode_db(db_file)
                        if limit_per_harness is not None:
                            convs = convs[:limit_per_harness]
                        for conv in convs:
                            res = self.store.upsert_conversation(conv)
                            if res.status == "inserted":
                                inserted += 1
                            elif res.status == "updated":
                                updated += 1
                            else:
                                reused += 1
                        self.store.upsert_watermark(
                            source_path=db_file,
                            source_app="opencode",
                            inode=stat.st_ino,
                            size_bytes=stat.st_size,
                            mtime_ns=stat.st_mtime_ns,
                            byte_offset=stat.st_size,
                            content_hash=f"count:{len(convs)}",
                            conversation_id="opencode:batch",
                        )
                    except Exception as exc:
                        errors.append(
                            {
                                "harness": harness,
                                "path": str(db_file),
                                "error": f"{type(exc).__name__}: {exc}",
                            }
                        )

                elif harness == "cursor":
                    vscdb = root / "state.vscdb"
                    if not vscdb.is_file():
                        continue
                    files_discovered += 1
                    try:
                        stat = vscdb.stat()
                        wm = None if force else self.store.get_watermark(vscdb)
                        if (
                            wm is not None
                            and wm.inode == stat.st_ino
                            and wm.size_bytes == stat.st_size
                            and wm.mtime_ns == stat.st_mtime_ns
                        ):
                            watermarked_reused += 1
                            continue
                        convs = parse_cursor_vscdb(vscdb)
                        if limit_per_harness is not None:
                            convs = convs[:limit_per_harness]
                        for conv in convs:
                            res = self.store.upsert_conversation(conv)
                            if res.status == "inserted":
                                inserted += 1
                            elif res.status == "updated":
                                updated += 1
                            else:
                                reused += 1
                        self.store.upsert_watermark(
                            source_path=vscdb,
                            source_app="cursor",
                            inode=stat.st_ino,
                            size_bytes=stat.st_size,
                            mtime_ns=stat.st_mtime_ns,
                            byte_offset=stat.st_size,
                            content_hash=f"count:{len(convs)}",
                            conversation_id="cursor:batch",
                        )
                    except Exception as exc:
                        errors.append(
                            {
                                "harness": harness,
                                "path": str(vscdb),
                                "error": f"{type(exc).__name__}: {exc}",
                            }
                        )

        return HarnessScanReport(
            harnesses_scanned=selected,
            files_discovered=files_discovered,
            files_reused_via_watermark=watermarked_reused,
            inserted_count=inserted,
            updated_count=updated,
            reused_count=reused,
            skipped_empty_count=skipped_empty,
            errors=tuple(errors),
        )
