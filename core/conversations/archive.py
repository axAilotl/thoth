"""Compressed canonical turn bundle storage under raw/chat_archive/.

Retains the stripped conversational flow (user + assistant turns and compact
metadata) in zstd-compressed JSONL bundles (with automatic gzip fallback on
older Python runtimes lacking stdlib zstd or /usr/bin/zstd) so that 30-day
harness auto-deletion never destroys historical sessions and disk footprint
stays <5% of raw uncompressed logs.
"""

from __future__ import annotations

from dataclasses import dataclass
import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
from typing import Any

from .models import NormalizedConversation, NormalizedTurn

_ZSTD_MAGIC = b"\x28\xb5\x2f\xfd"
_GZIP_MAGIC = b"\x1f\x8b"
_SAFE_NAME_RE = re.compile(r"[^A-Za-z0-9._-]+")

try:
    from compression import zstd as _stdlib_zstd  # type: ignore[import-not-found]
except ImportError:
    _stdlib_zstd = None


def _compress_bytes(raw: bytes) -> tuple[bytes, str]:
    """Compress raw UTF-8 bytes with zstd if available, else gzip."""
    if _stdlib_zstd is not None:
        return _stdlib_zstd.compress(raw), ".jsonl.zst"
    try:
        proc = subprocess.run(
            ["zstd", "-q", "-3", "--stdout"],
            input=raw,
            capture_output=True,
            check=True,
            timeout=30,
        )
        if proc.stdout.startswith(_ZSTD_MAGIC):
            return proc.stdout, ".jsonl.zst"
    except (FileNotFoundError, subprocess.SubprocessError, OSError):
        pass
    return gzip.compress(raw, compresslevel=6), ".jsonl.gz"


def _decompress_bytes(compressed: bytes) -> bytes:
    """Decompress zstd or gzip bytes transparently via magic header inspection."""
    if compressed.startswith(_ZSTD_MAGIC):
        if _stdlib_zstd is not None:
            return _stdlib_zstd.decompress(compressed)
        proc = subprocess.run(
            ["zstd", "-d", "-q", "--stdout"],
            input=compressed,
            capture_output=True,
            check=True,
            timeout=30,
        )
        return proc.stdout
    if compressed.startswith(_GZIP_MAGIC):
        return gzip.decompress(compressed)
    return compressed


def _safe_filename(value: str) -> str:
    cleaned = _SAFE_NAME_RE.sub("_", value.strip()).strip("._-")
    digest = hashlib.sha256(value.encode("utf-8")).hexdigest()[:12]
    prefix = cleaned[:80] if cleaned else "session"
    return f"{prefix}-{digest}"


@dataclass(frozen=True)
class ArchivedConversationBundle:
    """Result of writing a compressed conversation bundle to disk."""

    archive_path: Path
    archive_sha256: str
    compressed_bytes: int
    uncompressed_bytes: int


def serialize_conversation_bundle(conversation: NormalizedConversation) -> bytes:
    """Serialize header + turns as canonical UTF-8 JSONL."""
    header = {
        "kind": "thoth_conversation_bundle_v1",
        "conversation_id": conversation.conversation_id,
        "native_id": conversation.native_id,
        "source_app": conversation.source_app,
        "source_category": conversation.source_category,
        "title": conversation.title,
        "summary": conversation.summary,
        "model": conversation.model,
        "workspace": conversation.workspace,
        "git_branch": conversation.git_branch,
        "project_id": conversation.project_id,
        "project_name": conversation.project_name,
        "parent_session_id": conversation.parent_session_id,
        "started_at": conversation.started_at,
        "ended_at": conversation.ended_at,
        "updated_at": conversation.updated_at,
        "files_touched": list(conversation.files_touched),
        "tool_names": list(conversation.tool_names),
        "tags": list(conversation.tags),
        "content_hash": conversation.resolved_content_hash,
    }
    lines = [
        json.dumps(header, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    ]
    for turn in conversation.turns:
        lines.append(
            json.dumps(
                turn.to_dict(),
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
            )
        )
    return ("\n".join(lines) + "\n").encode("utf-8")


def write_conversation_bundle(
    conversation: NormalizedConversation,
    *,
    archive_root: Path,
) -> ArchivedConversationBundle:
    """Atomically write compressed conversation JSONL bundle under archive_root."""
    raw_bytes = serialize_conversation_bundle(conversation)
    compressed, ext = _compress_bytes(raw_bytes)
    sha256_hex = "sha256:" + hashlib.sha256(compressed).hexdigest()

    app_dir = archive_root / _SAFE_NAME_RE.sub("_", conversation.source_app)
    app_dir.mkdir(parents=True, exist_ok=True)
    stem = _safe_filename(conversation.native_id)
    target_path = app_dir / f"{stem}{ext}"

    # Remove stale alternate extension if runtime switched between .gz and .zst
    for alt_ext in (".jsonl.zst", ".jsonl.gz"):
        if alt_ext != ext:
            alt_path = app_dir / f"{stem}{alt_ext}"
            if alt_path.exists():
                try:
                    alt_path.unlink()
                except OSError:
                    pass

    fd, tmp_name = tempfile.mkstemp(dir=str(app_dir), prefix=f".{stem}.", suffix=".tmp")
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(compressed)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_name, target_path)
    finally:
        if os.path.exists(tmp_name):
            try:
                os.unlink(tmp_name)
            except OSError:
                pass

    return ArchivedConversationBundle(
        archive_path=target_path,
        archive_sha256=sha256_hex,
        compressed_bytes=len(compressed),
        uncompressed_bytes=len(raw_bytes),
    )


def read_conversation_bundle(
    archive_path: str | Path,
) -> tuple[dict[str, Any], tuple[NormalizedTurn, ...]]:
    """Read and decompress a conversation bundle from disk."""
    path = Path(archive_path)
    raw = _decompress_bytes(path.read_bytes()).decode("utf-8")
    lines = [line for line in raw.splitlines() if line.strip()]
    if not lines:
        raise ValueError(f"Empty conversation bundle: {path}")
    header = json.loads(lines[0])
    turns = tuple(NormalizedTurn.from_dict(json.loads(line)) for line in lines[1:])
    return header, turns
