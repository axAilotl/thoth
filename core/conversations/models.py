"""Domain models and timestamp/hash normalizers for the Conversation Repository."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
import hashlib
import json
import re
from typing import Any, Iterable, Mapping

SOURCE_CATEGORY_WEB_EXPORT = "web_export"
SOURCE_CATEGORY_LOCAL_HARNESS = "local_harness"
VALID_SOURCE_CATEGORIES = frozenset(
    {
        SOURCE_CATEGORY_WEB_EXPORT,
        SOURCE_CATEGORY_LOCAL_HARNESS,
    }
)

CURATION_STATUS_ACTIVE = "active"
CURATION_STATUS_STARRED = "starred"
CURATION_STATUS_IGNORED = "ignored"
CURATION_STATUS_PROMOTED = "promoted"
VALID_CURATION_STATUSES = frozenset(
    {
        CURATION_STATUS_ACTIVE,
        CURATION_STATUS_STARRED,
        CURATION_STATUS_IGNORED,
        CURATION_STATUS_PROMOTED,
    }
)

QUALITY_TIER_NORMAL = "normal"
QUALITY_TIER_LOW_SIGNAL = "low_signal"
VALID_QUALITY_TIERS = frozenset(
    {
        QUALITY_TIER_NORMAL,
        QUALITY_TIER_LOW_SIGNAL,
    }
)

VALID_TURN_ROLES = frozenset({"user", "assistant", "system_note"})

_CLAUDE_UNSUPPORTED_BLOCK_RE = re.compile(
    r"^\s*```\s*\nThis block is not supported on your current device yet\.\n```\s*\n*",
    re.MULTILINE,
)


def strip_provider_artifacts(text: str) -> str:
    """Remove synthetic export placeholders injected by providers."""
    if not text:
        return ""
    cleaned = _CLAUDE_UNSUPPORTED_BLOCK_RE.sub("", str(text))
    return cleaned.strip()


def to_ccf_timestamp(value: Any) -> str | None:
    """Normalize ISO strings or epoch numbers to CCF 0.3.0 UTC millisecond form."""
    if value is None or isinstance(value, bool):
        return None
    dt: datetime | None = None
    if isinstance(value, (int, float)):
        ts = float(value)
        if ts <= 0:
            return None
        # Handle millisecond or microsecond timestamps
        if ts > 1e14:
            ts = ts / 1_000_000.0
        elif ts > 1e11:
            ts = ts / 1_000.0
        try:
            dt = datetime.fromtimestamp(ts, tz=timezone.utc)
        except (OSError, OverflowError, ValueError):
            return None
    elif isinstance(value, str):
        raw = value.strip()
        if not raw:
            return None
        if raw.isdigit():
            return to_ccf_timestamp(int(raw))
        try:
            return to_ccf_timestamp(float(raw))
        except ValueError:
            pass
        iso = raw[:-1] + "+00:00" if raw.endswith("Z") else raw
        try:
            dt = datetime.fromisoformat(iso)
        except ValueError:
            return None
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        else:
            dt = dt.astimezone(timezone.utc)
    elif isinstance(value, datetime):
        dt = (
            value.replace(tzinfo=timezone.utc)
            if value.tzinfo is None
            else value.astimezone(timezone.utc)
        )
    if dt is None:
        return None
    return dt.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def utc_now_ccf() -> str:
    """Return current UTC timestamp in CCF 0.3.0 millisecond format."""
    return (
        datetime.now(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


@dataclass(frozen=True)
class NormalizedTurn:
    """One conversational turn stripped of bulk tool-output noise."""

    turn_index: int
    role: str
    text: str
    timestamp: str | None = None
    model: str | None = None
    thinking_summary: str | None = None
    tool_calls: tuple[dict[str, Any], ...] = field(default_factory=tuple)
    attachments: tuple[dict[str, Any], ...] = field(default_factory=tuple)
    branch_note: str | None = None
    native_turn_id: str | None = None

    def __post_init__(self) -> None:
        if self.role not in VALID_TURN_ROLES:
            raise ValueError(f"Invalid turn role: {self.role!r}")
        if self.turn_index < 0:
            raise ValueError("turn_index must be non-negative")

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "turn_index": self.turn_index,
            "role": self.role,
            "text": self.text,
        }
        if self.timestamp:
            payload["timestamp"] = self.timestamp
        if self.model:
            payload["model"] = self.model
        if self.thinking_summary:
            payload["thinking_summary"] = self.thinking_summary
        if self.tool_calls:
            payload["tool_calls"] = [dict(tc) for tc in self.tool_calls]
        if self.attachments:
            payload["attachments"] = [dict(att) for att in self.attachments]
        if self.branch_note:
            payload["branch_note"] = self.branch_note
        if self.native_turn_id:
            payload["native_turn_id"] = self.native_turn_id
        return payload

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> NormalizedTurn:
        return cls(
            turn_index=int(data.get("turn_index", 0)),
            role=str(data.get("role", "user")),
            text=str(data.get("text", "")),
            timestamp=to_ccf_timestamp(data.get("timestamp")),
            model=str(data["model"]) if data.get("model") else None,
            thinking_summary=(
                str(data["thinking_summary"])
                if data.get("thinking_summary")
                else None
            ),
            tool_calls=tuple(
                dict(tc)
                for tc in (data.get("tool_calls") or ())
                if isinstance(tc, Mapping)
            ),
            attachments=tuple(
                dict(att)
                for att in (data.get("attachments") or ())
                if isinstance(att, Mapping)
            ),
            branch_note=(
                str(data["branch_note"]) if data.get("branch_note") else None
            ),
            native_turn_id=(
                str(data["native_turn_id"])
                if data.get("native_turn_id")
                else None
            ),
        )


def compute_conversation_hash(
    *,
    source_app: str,
    native_id: str,
    title: str,
    turns: Iterable[NormalizedTurn],
) -> str:
    """Compute a deterministic SHA-256 over normalized conversational content."""
    canonical = {
        "source_app": source_app,
        "native_id": native_id,
        "title": title,
        "turns": [turn.to_dict() for turn in turns],
    }
    encoded = json.dumps(
        canonical, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")
    return "sha256:" + hashlib.sha256(encoded).hexdigest()


def classify_quality_tier(turns: tuple[NormalizedTurn, ...]) -> str:
    """Flag 0-turn, 1-turn aborted, or trivial test sessions as low_signal."""
    if not turns:
        return QUALITY_TIER_LOW_SIGNAL
    user_turns = [t for t in turns if t.role == "user" and t.text.strip()]
    assistant_turns = [
        t for t in turns if t.role == "assistant" and t.text.strip()
    ]
    if not user_turns or not assistant_turns:
        return QUALITY_TIER_LOW_SIGNAL
    total_chars = sum(len(t.text.strip()) for t in turns)
    if len(turns) <= 2 and total_chars < 40:
        return QUALITY_TIER_LOW_SIGNAL
    first_user = user_turns[0].text.strip().lower()
    if len(user_turns) == 1 and first_user in {
        "exit",
        "quit",
        "/quit",
        "/exit",
        "/clear",
        "/permissions",
        "test",
        "hi",
        "hello",
    }:
        return QUALITY_TIER_LOW_SIGNAL
    return QUALITY_TIER_NORMAL


@dataclass(frozen=True)
class NormalizedConversation:
    """Canonical representation of an imported web chat or local agent session."""

    native_id: str
    source_app: str
    source_category: str
    title: str
    turns: tuple[NormalizedTurn, ...]
    summary: str | None = None
    model: str | None = None
    workspace: str | None = None
    git_branch: str | None = None
    project_id: str | None = None
    project_name: str | None = None
    parent_session_id: str | None = None
    started_at: str | None = None
    ended_at: str | None = None
    updated_at: str | None = None
    files_touched: tuple[str, ...] = field(default_factory=tuple)
    tool_names: tuple[str, ...] = field(default_factory=tuple)
    tags: tuple[str, ...] = field(default_factory=tuple)
    raw_locator: str | None = None
    raw_size_bytes: int = 0
    content_hash: str | None = None
    curation_status: str = CURATION_STATUS_ACTIVE
    quality_tier: str | None = None
    extra_metadata: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not self.native_id or not str(self.native_id).strip():
            raise ValueError("native_id cannot be empty")
        if not self.source_app or not str(self.source_app).strip():
            raise ValueError("source_app cannot be empty")
        if self.source_category not in VALID_SOURCE_CATEGORIES:
            raise ValueError(
                f"Invalid source_category: {self.source_category!r}"
            )
        if self.curation_status not in VALID_CURATION_STATUSES:
            raise ValueError(
                f"Invalid curation_status: {self.curation_status!r}"
            )

    @property
    def conversation_id(self) -> str:
        return f"{self.source_app}:{self.native_id}"

    @property
    def ccf_native_key(self) -> str:
        return f"conv:{self.source_app}:{self.native_id}"

    @property
    def resolved_content_hash(self) -> str:
        if self.content_hash and self.content_hash.startswith("sha256:"):
            return self.content_hash
        return compute_conversation_hash(
            source_app=self.source_app,
            native_id=self.native_id,
            title=self.title,
            turns=self.turns,
        )

    @property
    def resolved_quality_tier(self) -> str:
        if self.quality_tier in VALID_QUALITY_TIERS:
            return self.quality_tier
        return classify_quality_tier(self.turns)

    @property
    def user_turn_count(self) -> int:
        return sum(1 for t in self.turns if t.role == "user")

    @property
    def assistant_turn_count(self) -> int:
        return sum(1 for t in self.turns if t.role == "assistant")
