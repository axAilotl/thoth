"""SQLite WAL + FTS5 Conversation Store and CCF 0.3.0 binding.

Provides single-engine storage for web chat exports and local agent sessions:
- Strips tool-output bloat and stores zstd-compressed canonical turn bundles
  under raw/chat_archive/ so sessions survive 30-day harness auto-deletion.
- Indexes user prompts (weight 10.0) and assistant decisions (weight 3.0) in
  SQLite FTS5 (`conversation_fts`).
- Supports URI read-only (`mode=ro`) connections for concurrent Cissa and
  coding-agent MCP queries with zero lock contention.
- Upserts CCF 0.3.0 `record` (`type='conversation'`) into `ccf/metadata.sqlite3`.
"""

from __future__ import annotations

from contextlib import closing, contextmanager
from dataclasses import dataclass, replace
import json
import logging
from pathlib import Path
import re
import sqlite3
from typing import Any, Iterable, Iterator, Mapping

from core.ccf_metadata import open_metadata_service
from core.config import Config, config as default_config
from core.path_layout import PathLayout, build_path_layout
from core.prompt_security import (
    prompt_security_metadata_for_text,
    prompt_security_policy_for_metadata,
)
from core.sensitive_redaction import redact_sensitive_text

from .archive import read_conversation_bundle, write_conversation_bundle
from .models import (
    CURATION_STATUS_ACTIVE,
    CURATION_STATUS_IGNORED,
    CURATION_STATUS_PROMOTED,
    CURATION_STATUS_STARRED,
    QUALITY_TIER_LOW_SIGNAL,
    QUALITY_TIER_NORMAL,
    VALID_CURATION_STATUSES,
    NormalizedConversation,
    NormalizedTurn,
    to_ccf_timestamp,
    utc_now_ccf,
)

logger = logging.getLogger(__name__)

_TOKEN_RE = re.compile(r"[A-Za-z0-9_]+")

_SCHEMA_SQL: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS conversation_sessions (
        conversation_id TEXT PRIMARY KEY,
        native_id TEXT NOT NULL,
        source_app TEXT NOT NULL,
        source_category TEXT NOT NULL,
        title TEXT NOT NULL,
        summary TEXT NOT NULL DEFAULT '',
        model TEXT NOT NULL DEFAULT '',
        workspace TEXT NOT NULL DEFAULT '',
        git_branch TEXT NOT NULL DEFAULT '',
        project_id TEXT NOT NULL DEFAULT '',
        project_name TEXT NOT NULL DEFAULT '',
        parent_session_id TEXT NOT NULL DEFAULT '',
        started_at TEXT NOT NULL DEFAULT '',
        ended_at TEXT NOT NULL DEFAULT '',
        updated_at TEXT NOT NULL,
        turn_count INTEGER NOT NULL DEFAULT 0,
        user_turn_count INTEGER NOT NULL DEFAULT 0,
        assistant_turn_count INTEGER NOT NULL DEFAULT 0,
        files_touched_json TEXT NOT NULL DEFAULT '[]',
        tool_names_json TEXT NOT NULL DEFAULT '[]',
        tags_json TEXT NOT NULL DEFAULT '[]',
        raw_locator TEXT NOT NULL DEFAULT '',
        raw_size_bytes INTEGER NOT NULL DEFAULT 0,
        archive_path TEXT NOT NULL DEFAULT '',
        archive_sha256 TEXT NOT NULL DEFAULT '',
        compressed_bytes INTEGER NOT NULL DEFAULT 0,
        uncompressed_bytes INTEGER NOT NULL DEFAULT 0,
        content_hash TEXT NOT NULL,
        curation_status TEXT NOT NULL DEFAULT 'active',
        quality_tier TEXT NOT NULL DEFAULT 'normal',
        promoted_vault_path TEXT NOT NULL DEFAULT '',
        ccf_object_id TEXT NOT NULL DEFAULT '',
        source_security_status TEXT NOT NULL DEFAULT 'allowed',
        source_trust_score REAL NOT NULL DEFAULT 1.0,
        security_pattern_ids_json TEXT NOT NULL DEFAULT '[]',
        redaction_count INTEGER NOT NULL DEFAULT 0,
        extra_metadata_json TEXT NOT NULL DEFAULT '{}',
        indexed_at TEXT NOT NULL
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_conv_sessions_source_app
    ON conversation_sessions (source_app, updated_at DESC)
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_conv_sessions_workspace
    ON conversation_sessions (workspace, updated_at DESC)
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_conv_sessions_curation
    ON conversation_sessions (curation_status, quality_tier, updated_at DESC)
    """,
    """
    CREATE TABLE IF NOT EXISTS conversation_turns (
        conversation_id TEXT NOT NULL,
        turn_index INTEGER NOT NULL,
        role TEXT NOT NULL,
        timestamp TEXT NOT NULL DEFAULT '',
        model TEXT NOT NULL DEFAULT '',
        text TEXT NOT NULL,
        thinking_summary TEXT NOT NULL DEFAULT '',
        tool_calls_json TEXT NOT NULL DEFAULT '[]',
        attachments_json TEXT NOT NULL DEFAULT '[]',
        branch_note TEXT NOT NULL DEFAULT '',
        native_turn_id TEXT NOT NULL DEFAULT '',
        PRIMARY KEY (conversation_id, turn_index)
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_conv_turns_role
    ON conversation_turns (conversation_id, role, turn_index)
    """,
    """
    CREATE VIRTUAL TABLE IF NOT EXISTS conversation_fts
    USING fts5(
        conversation_id UNINDEXED,
        title,
        user_text,
        assistant_text,
        workspace,
        metadata_text,
        tokenize = 'unicode61'
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS conversation_ingest_watermarks (
        source_path TEXT PRIMARY KEY,
        source_app TEXT NOT NULL,
        inode INTEGER NOT NULL DEFAULT 0,
        size_bytes INTEGER NOT NULL DEFAULT 0,
        mtime_ns INTEGER NOT NULL DEFAULT 0,
        byte_offset INTEGER NOT NULL DEFAULT 0,
        content_hash TEXT NOT NULL DEFAULT '',
        conversation_id TEXT NOT NULL DEFAULT '',
        updated_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS archivist_corpus_documents (
        candidate_key TEXT PRIMARY KEY,
        path TEXT NOT NULL,
        scope TEXT NOT NULL,
        scope_relative_path TEXT NOT NULL,
        source_type TEXT NOT NULL,
        file_type TEXT NOT NULL,
        title TEXT NOT NULL,
        tags_json TEXT NOT NULL,
        content_text TEXT NOT NULL,
        search_corpus TEXT NOT NULL,
        source_hash TEXT NOT NULL,
        size_bytes INTEGER NOT NULL,
        updated_at TEXT NOT NULL,
        source_id TEXT,
        source_key TEXT NOT NULL DEFAULT '',
        source_trust_score REAL NOT NULL DEFAULT 1.0,
        source_trust_reason TEXT NOT NULL DEFAULT 'prompt_security_allowed',
        source_security_status TEXT NOT NULL DEFAULT 'allowed',
        source_security_pattern_ids_json TEXT NOT NULL DEFAULT '[]',
        artifact_id TEXT,
        event_id TEXT,
        privacy_class TEXT NOT NULL DEFAULT 'unspecified',
        retention_class TEXT NOT NULL DEFAULT 'unspecified',
        indexed_at TEXT NOT NULL
    )
    """,
    """
    CREATE VIRTUAL TABLE IF NOT EXISTS archivist_corpus_fts
    USING fts5(
        candidate_key UNINDEXED,
        title,
        tags,
        path,
        source_type,
        content,
        tokenize = 'unicode61'
    )
    """,
)


@dataclass(frozen=True)
class UpsertConversationResult:
    """Result of upserting one NormalizedConversation into the store."""

    conversation_id: str
    status: str  # "inserted" | "updated" | "reused"
    ccf_object_id: str | None
    archive_path: str
    compressed_bytes: int
    uncompressed_bytes: int
    curation_status: str
    quality_tier: str


@dataclass(frozen=True)
class WatermarkRecord:
    """Incremental scan checkpoint for a local harness file."""

    source_path: str
    source_app: str
    inode: int
    size_bytes: int
    mtime_ns: int
    byte_offset: int
    content_hash: str
    conversation_id: str
    updated_at: str


def build_fts_match_expression(query_text: str) -> str:
    """Build a safe SQLite FTS5 MATCH expression from user search text."""
    raw = str(query_text or "").strip()
    if not raw or raw == "*":
        return ""
    tokens = _TOKEN_RE.findall(raw)
    if not tokens:
        raise ValueError("Search query must contain at least one alphanumeric token")
    if len(tokens) == 1:
        return f'"{tokens[0]}"'
    # Prefer AND when <=4 tokens, OR fallback handled by caller if needed
    return " AND ".join(f'"{token}"' for token in tokens[:12])


def build_fts_or_expression(query_text: str) -> str:
    tokens = _TOKEN_RE.findall(str(query_text or "").strip())
    if not tokens:
        return ""
    return " OR ".join(f'"{token}"' for token in dict.fromkeys(tokens[:12]))


def _redact_turn(turn: NormalizedTurn) -> tuple[NormalizedTurn, int]:
    redacted_body = redact_sensitive_text(turn.text)
    count = len(redacted_body.findings)
    thinking = turn.thinking_summary
    if thinking:
        redacted_thinking = redact_sensitive_text(thinking)
        thinking = redacted_thinking.redacted_text
        count += len(redacted_thinking.findings)
    if count == 0:
        return turn, 0
    return (
        replace(
            turn,
            text=redacted_body.redacted_text,
            thinking_summary=thinking,
        ),
        count,
    )


class ConversationStore:
    """Durable SQLite WAL + FTS5 store for conversations and agent sessions."""

    def __init__(
        self,
        runtime_config: Config | None = None,
        *,
        db_path: str | Path | None = None,
        archive_root: str | Path | None = None,
        layout: PathLayout | None = None,
        ccf_service: Any | None = None,
        read_only: bool = False,
    ) -> None:
        self.config = runtime_config or default_config
        self.read_only = read_only
        self.layout = layout or (
            build_path_layout(self.config) if db_path is None else None
        )
        if db_path is not None:
            self.db_path = Path(db_path)
        elif self.layout is not None:
            self.db_path = self.layout.database_path
        else:
            raise ValueError("db_path or layout is required")

        if archive_root is not None:
            self.archive_root = Path(archive_root)
        elif self.layout is not None:
            self.archive_root = self.layout.system_root / "chat_archive"
        else:
            self.archive_root = self.db_path.parent / "chat_archive"

        self._ccf_service = ccf_service
        if not self.read_only:
            self.ensure_tables()

    @contextmanager
    def _connect(self, *, read_only: bool | None = None) -> Iterator[sqlite3.Connection]:
        ro = self.read_only if read_only is None else read_only
        if ro:
            if not self.db_path.exists():
                raise FileNotFoundError(f"Database does not exist: {self.db_path}")
            uri = f"{self.db_path.resolve().as_uri()}?mode=ro"
            conn = sqlite3.connect(uri, uri=True, timeout=15.0)
            conn.row_factory = sqlite3.Row
            try:
                conn.execute("PRAGMA query_only = ON")
                yield conn
            finally:
                conn.close()
            return

        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(str(self.db_path), timeout=30.0)
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
            conn.execute("PRAGMA busy_timeout=30000")
            conn.execute("PRAGMA foreign_keys=ON")
            with conn:
                yield conn
        finally:
            conn.close()

    def ensure_tables(self) -> None:
        if self.read_only:
            return
        with self._connect(read_only=False) as conn:
            for stmt in _SCHEMA_SQL:
                conn.execute(stmt)

    def _resolve_ccf_service(self) -> Any | None:
        if self._ccf_service is not None:
            return self._ccf_service
        if self.read_only:
            return None
        try:
            self._ccf_service = open_metadata_service(
                self.config, layout=self.layout
            )
        except Exception:
            logger.debug("CCF metadata service unavailable", exc_info=True)
            self._ccf_service = None
        return self._ccf_service

    def upsert_conversation(
        self, conversation: NormalizedConversation
    ) -> UpsertConversationResult:
        """Upsert one conversation, its compressed turn bundle, FTS5 row, and CCF record."""
        if self.read_only:
            raise RuntimeError("Cannot upsert into a read-only ConversationStore")

        conv_id = conversation.conversation_id
        now = utc_now_ccf()
        started_at = to_ccf_timestamp(conversation.started_at) or ""
        ended_at = to_ccf_timestamp(conversation.ended_at) or ""
        updated_at = (
            to_ccf_timestamp(conversation.updated_at)
            or ended_at
            or started_at
            or now
        )

        # Redact secrets before writing archive or search index
        redacted_turns: list[NormalizedTurn] = []
        redaction_count = 0
        for turn in conversation.turns:
            r_turn, r_count = _redact_turn(turn)
            redacted_turns.append(r_turn)
            redaction_count += r_count
        clean_conv = replace(
            conversation,
            turns=tuple(redacted_turns),
            started_at=started_at or None,
            ended_at=ended_at or None,
            updated_at=updated_at,
        )
        content_hash = clean_conv.resolved_content_hash
        quality_tier = clean_conv.resolved_quality_tier

        with self._connect(read_only=False) as conn:
            existing = conn.execute(
                """
                SELECT conversation_id, content_hash, curation_status,
                       promoted_vault_path, archive_path, archive_sha256,
                       compressed_bytes, uncompressed_bytes, ccf_object_id,
                       quality_tier
                FROM conversation_sessions
                WHERE conversation_id = ?
                """,
                (conv_id,),
            ).fetchone()

            if existing is not None:
                preserved_curation = str(existing["curation_status"] or CURATION_STATUS_ACTIVE)
                # Only override preserved curation if caller explicitly passed non-default
                if (
                    conversation.curation_status != CURATION_STATUS_ACTIVE
                    and conversation.curation_status in VALID_CURATION_STATUSES
                ):
                    preserved_curation = conversation.curation_status
                preserved_vault_path = str(existing["promoted_vault_path"] or "")
                existing_archive = str(existing["archive_path"] or "")
                if (
                    existing["content_hash"] == content_hash
                    and existing_archive
                    and Path(existing_archive).is_file()
                ):
                    ccf_id = str(existing["ccf_object_id"] or "")
                    if not ccf_id:
                        ccf_id = self._sync_ccf_conversation(
                            clean_conv,
                            archive_path=Path(existing_archive),
                            archive_sha256=str(existing["archive_sha256"]),
                            curation_status=preserved_curation,
                            quality_tier=str(existing["quality_tier"] or quality_tier),
                        )
                        if ccf_id:
                            conn.execute(
                                "UPDATE conversation_sessions SET ccf_object_id = ? WHERE conversation_id = ?",
                                (ccf_id, conv_id),
                            )
                    return UpsertConversationResult(
                        conversation_id=conv_id,
                        status="reused",
                        ccf_object_id=ccf_id or None,
                        archive_path=existing_archive,
                        compressed_bytes=int(existing["compressed_bytes"] or 0),
                        uncompressed_bytes=int(existing["uncompressed_bytes"] or 0),
                        curation_status=preserved_curation,
                        quality_tier=str(existing["quality_tier"] or quality_tier),
                    )
            else:
                preserved_curation = clean_conv.curation_status
                preserved_vault_path = ""

            # Write compressed canonical bundle
            bundle = write_conversation_bundle(
                clean_conv, archive_root=self.archive_root
            )

            # Prompt-security scan over user + assistant prose
            combined_text = "\n\n".join(
                f"[{t.role}] {t.text}" for t in clean_conv.turns if t.text
            )
            sec_meta = prompt_security_metadata_for_text(
                combined_text,
                source_label=f"conversation:{conv_id}",
                scope="context",
            )
            sec_policy = prompt_security_policy_for_metadata(
                sec_meta,
                source_type="conversation",
                source_label=clean_conv.source_app,
                source_path=clean_conv.raw_locator or str(bundle.archive_path),
            )
            sec_status = str(sec_policy.get("status") or "allowed")
            pattern_ids = list(sec_policy.get("pattern_ids") or ())
            trust_score = 1.0 if sec_status == "allowed" else (0.4 if sec_status == "needs_review" else 0.0)

            ccf_id = self._sync_ccf_conversation(
                clean_conv,
                archive_path=bundle.archive_path,
                archive_sha256=bundle.archive_sha256,
                curation_status=preserved_curation,
                quality_tier=quality_tier,
            )

            status = "updated" if existing is not None else "inserted"
            conn.execute(
                """
                INSERT INTO conversation_sessions (
                    conversation_id, native_id, source_app, source_category,
                    title, summary, model, workspace, git_branch,
                    project_id, project_name, parent_session_id,
                    started_at, ended_at, updated_at,
                    turn_count, user_turn_count, assistant_turn_count,
                    files_touched_json, tool_names_json, tags_json,
                    raw_locator, raw_size_bytes,
                    archive_path, archive_sha256, compressed_bytes, uncompressed_bytes,
                    content_hash, curation_status, quality_tier, promoted_vault_path,
                    ccf_object_id, source_security_status, source_trust_score,
                    security_pattern_ids_json, redaction_count, extra_metadata_json,
                    indexed_at
                ) VALUES (
                    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                    ?, ?, ?, ?, ?, ?, ?
                )
                ON CONFLICT(conversation_id) DO UPDATE SET
                    title = excluded.title,
                    summary = excluded.summary,
                    model = excluded.model,
                    workspace = excluded.workspace,
                    git_branch = excluded.git_branch,
                    project_id = excluded.project_id,
                    project_name = excluded.project_name,
                    parent_session_id = excluded.parent_session_id,
                    started_at = excluded.started_at,
                    ended_at = excluded.ended_at,
                    updated_at = excluded.updated_at,
                    turn_count = excluded.turn_count,
                    user_turn_count = excluded.user_turn_count,
                    assistant_turn_count = excluded.assistant_turn_count,
                    files_touched_json = excluded.files_touched_json,
                    tool_names_json = excluded.tool_names_json,
                    tags_json = excluded.tags_json,
                    raw_locator = excluded.raw_locator,
                    raw_size_bytes = excluded.raw_size_bytes,
                    archive_path = excluded.archive_path,
                    archive_sha256 = excluded.archive_sha256,
                    compressed_bytes = excluded.compressed_bytes,
                    uncompressed_bytes = excluded.uncompressed_bytes,
                    content_hash = excluded.content_hash,
                    curation_status = excluded.curation_status,
                    quality_tier = excluded.quality_tier,
                    promoted_vault_path = excluded.promoted_vault_path,
                    ccf_object_id = CASE
                        WHEN excluded.ccf_object_id != '' THEN excluded.ccf_object_id
                        ELSE conversation_sessions.ccf_object_id
                    END,
                    source_security_status = excluded.source_security_status,
                    source_trust_score = excluded.source_trust_score,
                    security_pattern_ids_json = excluded.security_pattern_ids_json,
                    redaction_count = excluded.redaction_count,
                    extra_metadata_json = excluded.extra_metadata_json,
                    indexed_at = excluded.indexed_at
                """,
                (
                    conv_id,
                    clean_conv.native_id,
                    clean_conv.source_app,
                    clean_conv.source_category,
                    clean_conv.title or clean_conv.native_id,
                    clean_conv.summary or "",
                    clean_conv.model or "",
                    clean_conv.workspace or "",
                    clean_conv.git_branch or "",
                    clean_conv.project_id or "",
                    clean_conv.project_name or "",
                    clean_conv.parent_session_id or "",
                    started_at,
                    ended_at,
                    updated_at,
                    len(clean_conv.turns),
                    clean_conv.user_turn_count,
                    clean_conv.assistant_turn_count,
                    json.dumps(list(clean_conv.files_touched), ensure_ascii=False),
                    json.dumps(list(clean_conv.tool_names), ensure_ascii=False),
                    json.dumps(list(clean_conv.tags), ensure_ascii=False),
                    clean_conv.raw_locator or "",
                    int(clean_conv.raw_size_bytes or 0),
                    str(bundle.archive_path),
                    bundle.archive_sha256,
                    bundle.compressed_bytes,
                    bundle.uncompressed_bytes,
                    content_hash,
                    preserved_curation,
                    quality_tier,
                    preserved_vault_path,
                    ccf_id,
                    sec_status,
                    trust_score,
                    json.dumps(pattern_ids, ensure_ascii=False),
                    redaction_count,
                    json.dumps(dict(clean_conv.extra_metadata), ensure_ascii=False),
                    now,
                ),
            )

            conn.execute(
                "DELETE FROM conversation_turns WHERE conversation_id = ?",
                (conv_id,),
            )
            if clean_conv.turns:
                conn.executemany(
                    """
                    INSERT INTO conversation_turns (
                        conversation_id, turn_index, role, timestamp, model,
                        text, thinking_summary, tool_calls_json,
                        attachments_json, branch_note, native_turn_id
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    [
                        (
                            conv_id,
                            t.turn_index,
                            t.role,
                            t.timestamp or "",
                            t.model or "",
                            t.text,
                            t.thinking_summary or "",
                            json.dumps(list(t.tool_calls), ensure_ascii=False),
                            json.dumps(list(t.attachments), ensure_ascii=False),
                            t.branch_note or "",
                            t.native_turn_id or "",
                        )
                        for t in clean_conv.turns
                    ],
                )

            user_text = "\n\n".join(
                t.text for t in clean_conv.turns if t.role == "user" and t.text
            )
            assistant_parts: list[str] = []
            for t in clean_conv.turns:
                if t.role == "assistant":
                    if t.thinking_summary:
                        assistant_parts.append(t.thinking_summary)
                    if t.text:
                        assistant_parts.append(t.text)
            assistant_text = "\n\n".join(assistant_parts)
            metadata_text = " ".join(
                part
                for part in (
                    clean_conv.source_app,
                    clean_conv.model or "",
                    clean_conv.git_branch or "",
                    clean_conv.project_name or "",
                    " ".join(clean_conv.files_touched),
                    " ".join(clean_conv.tool_names),
                    " ".join(clean_conv.tags),
                )
                if part
            )

            conn.execute(
                "DELETE FROM conversation_fts WHERE conversation_id = ?",
                (conv_id,),
            )
            conn.execute(
                """
                INSERT INTO conversation_fts (
                    conversation_id, title, user_text, assistant_text,
                    workspace, metadata_text
                ) VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    conv_id,
                    clean_conv.title or clean_conv.native_id,
                    user_text,
                    assistant_text,
                    clean_conv.workspace or "",
                    metadata_text,
                ),
            )

            self._sync_corpus_document_row(
                conn,
                conv_id=conv_id,
                source_app=clean_conv.source_app,
                native_id=clean_conv.native_id,
                title=clean_conv.title or clean_conv.native_id,
                tags=clean_conv.tags,
                combined_text=combined_text,
                metadata_text=metadata_text,
                archive_path=str(bundle.archive_path),
                content_hash=content_hash,
                uncompressed_bytes=bundle.uncompressed_bytes,
                updated_at=updated_at,
                ccf_id=ccf_id,
                sec_status=sec_status,
                trust_score=trust_score,
                pattern_ids=pattern_ids,
                curation_status=preserved_curation,
                quality_tier=quality_tier,
                indexed_at=now,
            )

        return UpsertConversationResult(
            conversation_id=conv_id,
            status=status,
            ccf_object_id=ccf_id or None,
            archive_path=str(bundle.archive_path),
            compressed_bytes=bundle.compressed_bytes,
            uncompressed_bytes=bundle.uncompressed_bytes,
            curation_status=preserved_curation,
            quality_tier=quality_tier,
        )

    def _sync_ccf_conversation(
        self,
        conversation: NormalizedConversation,
        *,
        archive_path: Path,
        archive_sha256: str,
        curation_status: str,
        quality_tier: str,
    ) -> str:
        service = self._resolve_ccf_service()
        if service is None:
            return ""
        try:
            rec = service.record_conversation(
                conversation_id=conversation.conversation_id,
                native_id=conversation.native_id,
                source_app=conversation.source_app,
                source_category=conversation.source_category,
                title=conversation.title,
                model=conversation.model,
                workspace=conversation.workspace,
                git_branch=conversation.git_branch,
                project_name=conversation.project_name,
                started_at=conversation.started_at,
                ended_at=conversation.ended_at,
                turn_count=len(conversation.turns),
                user_turn_count=conversation.user_turn_count,
                assistant_turn_count=conversation.assistant_turn_count,
                archive_path=archive_path,
                archive_sha256=archive_sha256,
                curation_status=curation_status,
                quality_tier=quality_tier,
                files_touched=conversation.files_touched,
                tool_names=conversation.tool_names,
            )
            return str(rec.get("id") or "")
        except Exception as exc:
            service.report_problem(
                "conversation",
                conversation.conversation_id,
                exc,
                path=archive_path,
            )
            return ""

    @staticmethod
    def _sync_corpus_document_row(
        conn: sqlite3.Connection,
        *,
        conv_id: str,
        source_app: str,
        native_id: str,
        title: str,
        tags: Iterable[str],
        combined_text: str,
        metadata_text: str,
        archive_path: str,
        content_hash: str,
        uncompressed_bytes: int,
        updated_at: str,
        ccf_id: str,
        sec_status: str,
        trust_score: float,
        pattern_ids: list[str],
        curation_status: str,
        quality_tier: str,
        indexed_at: str,
    ) -> None:
        rel_path = f"chat_archive/{source_app}/{native_id}"
        cand_key = f"raw:{rel_path}"
        conn.execute(
            "DELETE FROM archivist_corpus_fts WHERE candidate_key = ?",
            (cand_key,),
        )
        if (
            curation_status == CURATION_STATUS_IGNORED
            or quality_tier == QUALITY_TIER_LOW_SIGNAL
            or not combined_text.strip()
        ):
            conn.execute(
                "DELETE FROM archivist_corpus_documents WHERE candidate_key = ?",
                (cand_key,),
            )
            return
        tags_list = list(tags)
        search_corpus = f"{title}\n{metadata_text}\n{combined_text}".strip()
        conn.execute(
            """
            INSERT INTO archivist_corpus_documents (
                candidate_key, path, scope, scope_relative_path, source_type,
                file_type, title, tags_json, content_text, search_corpus,
                source_hash, size_bytes, updated_at, source_id, source_key,
                source_trust_score, source_trust_reason, source_security_status,
                source_security_pattern_ids_json, artifact_id, event_id,
                privacy_class, retention_class, indexed_at
            ) VALUES (
                ?, ?, 'raw', ?, 'conversation', 'jsonl', ?, ?, ?, ?, ?, ?, ?, ?, ?,
                ?, 'prompt_security_allowed', ?, ?, ?, NULL, 'private', 'durable', ?
            )
            ON CONFLICT(candidate_key) DO UPDATE SET
                path = excluded.path,
                title = excluded.title,
                tags_json = excluded.tags_json,
                content_text = excluded.content_text,
                search_corpus = excluded.search_corpus,
                source_hash = excluded.source_hash,
                size_bytes = excluded.size_bytes,
                updated_at = excluded.updated_at,
                source_trust_score = excluded.source_trust_score,
                source_security_status = excluded.source_security_status,
                source_security_pattern_ids_json = excluded.source_security_pattern_ids_json,
                artifact_id = excluded.artifact_id,
                indexed_at = excluded.indexed_at
            """,
            (
                cand_key,
                archive_path,
                rel_path,
                title,
                json.dumps(tags_list, ensure_ascii=False),
                combined_text,
                search_corpus,
                content_hash,
                int(uncompressed_bytes),
                updated_at,
                conv_id,
                conv_id,
                float(trust_score),
                sec_status,
                json.dumps(pattern_ids, ensure_ascii=False),
                ccf_id or conv_id,
                indexed_at,
            ),
        )
        conn.execute(
            """
            INSERT INTO archivist_corpus_fts (
                candidate_key, title, tags, path, source_type, content
            ) VALUES (?, ?, ?, ?, 'conversation', ?)
            """,
            (
                cand_key,
                title,
                " ".join(tags_list),
                rel_path,
                search_corpus,
            ),
        )

    # ------------------------------------------------------------------
    # Watermark tracking for incremental local harness scanning
    # ------------------------------------------------------------------
    def get_watermark(self, source_path: str | Path) -> WatermarkRecord | None:
        key = str(Path(source_path).resolve())
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM conversation_ingest_watermarks WHERE source_path = ?",
                (key,),
            ).fetchone()
        if row is None:
            return None
        return WatermarkRecord(
            source_path=str(row["source_path"]),
            source_app=str(row["source_app"]),
            inode=int(row["inode"] or 0),
            size_bytes=int(row["size_bytes"] or 0),
            mtime_ns=int(row["mtime_ns"] or 0),
            byte_offset=int(row["byte_offset"] or 0),
            content_hash=str(row["content_hash"] or ""),
            conversation_id=str(row["conversation_id"] or ""),
            updated_at=str(row["updated_at"] or ""),
        )

    def upsert_watermark(
        self,
        *,
        source_path: str | Path,
        source_app: str,
        inode: int,
        size_bytes: int,
        mtime_ns: int,
        byte_offset: int,
        content_hash: str,
        conversation_id: str,
    ) -> None:
        if self.read_only:
            raise RuntimeError("Cannot write watermarks in read-only mode")
        key = str(Path(source_path).resolve())
        now = utc_now_ccf()
        with self._connect(read_only=False) as conn:
            conn.execute(
                """
                INSERT INTO conversation_ingest_watermarks (
                    source_path, source_app, inode, size_bytes, mtime_ns,
                    byte_offset, content_hash, conversation_id, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(source_path) DO UPDATE SET
                    source_app = excluded.source_app,
                    inode = excluded.inode,
                    size_bytes = excluded.size_bytes,
                    mtime_ns = excluded.mtime_ns,
                    byte_offset = excluded.byte_offset,
                    content_hash = excluded.content_hash,
                    conversation_id = excluded.conversation_id,
                    updated_at = excluded.updated_at
                """,
                (
                    key,
                    source_app,
                    int(inode),
                    int(size_bytes),
                    int(mtime_ns),
                    int(byte_offset),
                    content_hash,
                    conversation_id,
                    now,
                ),
            )

    # ------------------------------------------------------------------
    # Curation & Triage (star, ignore, active, promoted)
    # ------------------------------------------------------------------
    def set_curation_status(
        self,
        conversation_id: str,
        curation_status: str,
        *,
        promoted_vault_path: str | None = None,
    ) -> dict[str, Any]:
        if self.read_only:
            raise RuntimeError("Cannot mutate curation status in read-only mode")
        if curation_status not in VALID_CURATION_STATUSES:
            raise ValueError(f"Invalid curation_status: {curation_status!r}")
        with self._connect(read_only=False) as conn:
            row = conn.execute(
                "SELECT * FROM conversation_sessions WHERE conversation_id = ?",
                (conversation_id,),
            ).fetchone()
            if row is None:
                raise KeyError(f"Conversation not found: {conversation_id}")
            vault_path = (
                promoted_vault_path
                if promoted_vault_path is not None
                else str(row["promoted_vault_path"] or "")
            )
            conn.execute(
                """
                UPDATE conversation_sessions
                SET curation_status = ?, promoted_vault_path = ?
                WHERE conversation_id = ?
                """,
                (curation_status, vault_path, conversation_id),
            )
            cand_key = f"raw:chat_archive/{row['source_app']}/{row['native_id']}"
            if curation_status == CURATION_STATUS_IGNORED:
                conn.execute(
                    "DELETE FROM archivist_corpus_fts WHERE candidate_key = ?",
                    (cand_key,),
                )
                conn.execute(
                    "DELETE FROM archivist_corpus_documents WHERE candidate_key = ?",
                    (cand_key,),
                )
        return self.get_conversation(conversation_id, include_turns=False)  # type: ignore[return-value]

    # ------------------------------------------------------------------
    # Read-Only Search, View, Expand, Context & Stats
    # ------------------------------------------------------------------
    def has_tables(self) -> bool:
        if not self.db_path.exists():
            return False
        with self._connect() as conn:
            names = {
                row[0]
                for row in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type IN ('table', 'view')"
                ).fetchall()
            }
        return {"conversation_sessions", "conversation_turns", "conversation_fts"}.issubset(
            names
        )

    def get_conversation(
        self,
        conversation_id: str,
        *,
        include_turns: bool = True,
    ) -> dict[str, Any] | None:
        if not self.has_tables():
            return None
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM conversation_sessions WHERE conversation_id = ?",
                (conversation_id,),
            ).fetchone()
            if row is None:
                # Allow lookup by bare native_id if unambiguous
                matches = conn.execute(
                    "SELECT * FROM conversation_sessions WHERE native_id = ? ORDER BY updated_at DESC",
                    (conversation_id,),
                ).fetchall()
                if len(matches) == 1:
                    row = matches[0]
                else:
                    return None
            session = self._row_to_session_dict(row)
            if include_turns:
                session["turns"] = self._load_turns_for_session(
                    conn,
                    conversation_id=session["conversation_id"],
                    archive_path=session["archive_path"],
                )
            return session

    def _load_turns_for_session(
        self,
        conn: sqlite3.Connection,
        *,
        conversation_id: str,
        archive_path: str,
    ) -> list[dict[str, Any]]:
        rows = conn.execute(
            """
            SELECT * FROM conversation_turns
            WHERE conversation_id = ?
            ORDER BY turn_index ASC
            """,
            (conversation_id,),
        ).fetchall()
        if rows:
            return [self._row_to_turn_dict(r) for r in rows]
        if archive_path and Path(archive_path).is_file():
            _, turns = read_conversation_bundle(archive_path)
            return [t.to_dict() for t in turns]
        return []

    def expand_conversation(
        self,
        conversation_id: str,
        *,
        turn_index: int = 0,
        context_turns: int = 3,
    ) -> dict[str, Any]:
        """Return a bounded window of turns around turn_index with full session metadata."""
        session = self.get_conversation(conversation_id, include_turns=True)
        if session is None:
            raise KeyError(f"Conversation not found: {conversation_id}")
        all_turns: list[dict[str, Any]] = session.pop("turns", [])
        ctx = max(0, int(context_turns))
        target = max(0, int(turn_index))
        start = max(0, target - ctx)
        end = min(len(all_turns), target + ctx + 1)
        window = [
            t
            for t in all_turns
            if start <= int(t.get("turn_index", 0)) < end
        ]
        if not window and all_turns:
            window = all_turns[: min(len(all_turns), 2 * ctx + 1)]
        return {
            "conversation": session,
            "target_turn_index": target,
            "context_turns": ctx,
            "total_turns": len(all_turns),
            "turns": window,
        }

    def find_related_context(
        self,
        conversation_id: str,
        *,
        limit: int = 10,
    ) -> dict[str, Any]:
        """Find parent/child subagent sessions and same-workspace cluster sessions."""
        session = self.get_conversation(conversation_id, include_turns=False)
        if session is None:
            raise KeyError(f"Conversation not found: {conversation_id}")
        conv_id = session["conversation_id"]
        native_id = session["native_id"]
        parent_id = session.get("parent_session_id") or ""
        workspace = session.get("workspace") or ""

        with self._connect() as conn:
            lineage_rows = conn.execute(
                """
                SELECT * FROM conversation_sessions
                WHERE conversation_id != ?
                  AND (
                    parent_session_id IN (?, ?)
                    OR native_id = ?
                    OR conversation_id = ?
                  )
                ORDER BY updated_at DESC
                LIMIT ?
                """,
                (conv_id, conv_id, native_id, parent_id, parent_id, limit),
            ).fetchall()

            workspace_rows = []
            if workspace:
                workspace_rows = conn.execute(
                    """
                    SELECT * FROM conversation_sessions
                    WHERE conversation_id != ?
                      AND workspace = ?
                      AND curation_status != 'ignored'
                    ORDER BY updated_at DESC
                    LIMIT ?
                    """,
                    (conv_id, workspace, limit),
                ).fetchall()

        return {
            "conversation": session,
            "lineage": [self._row_to_session_dict(r) for r in lineage_rows],
            "workspace_cluster": [
                self._row_to_session_dict(r) for r in workspace_rows
            ],
        }

    def search(
        self,
        query: str = "*",
        *,
        source_apps: Iterable[str] = (),
        source_category: str | None = None,
        workspace: str | None = None,
        role: str | None = None,
        curation_statuses: Iterable[str] = (),
        include_ignored: bool = False,
        include_low_signal: bool = False,
        include_quarantined: bool = False,
        model: str | None = None,
        file_touched: str | None = None,
        time_after: str | None = None,
        time_before: str | None = None,
        limit: int = 20,
        fields_mode: str = "summary",
    ) -> dict[str, Any]:
        """Search conversations and return ranked hits plus facet aggregations."""
        if not self.has_tables():
            return {
                "query": query,
                "total_matches": 0,
                "hits": [],
                "aggregations": {
                    "source_app": [],
                    "workspace": [],
                    "curation_status": [],
                },
            }

        bounded_limit = max(1, min(int(limit or 20), 200))
        q_str = str(query or "").strip()
        is_wildcard = not q_str or q_str == "*"

        where_clauses: list[str] = []
        params: list[Any] = []

        apps = [a.strip() for a in source_apps if a and a.strip()]
        if apps:
            placeholders = ",".join("?" for _ in apps)
            where_clauses.append(f"s.source_app IN ({placeholders})")
            params.extend(apps)

        if source_category:
            where_clauses.append("s.source_category = ?")
            params.append(source_category)

        if workspace:
            ws = workspace.strip().rstrip("/")
            where_clauses.append("(s.workspace = ? OR s.workspace LIKE ?)")
            params.extend([ws, f"{ws}/%"])

        statuses = [st.strip() for st in curation_statuses if st and st.strip()]
        if statuses:
            placeholders = ",".join("?" for _ in statuses)
            where_clauses.append(f"s.curation_status IN ({placeholders})")
            params.extend(statuses)
        elif not include_ignored:
            where_clauses.append("s.curation_status != ?")
            params.append(CURATION_STATUS_IGNORED)

        if not include_low_signal and not statuses:
            where_clauses.append("s.quality_tier != ?")
            params.append(QUALITY_TIER_LOW_SIGNAL)

        if not include_quarantined:
            where_clauses.append(
                "s.source_security_status IN ('allowed', 'override_approved')"
            )

        if model:
            where_clauses.append("s.model LIKE ?")
            params.append(f"%{model.strip()}%")

        if file_touched:
            where_clauses.append("s.files_touched_json LIKE ?")
            params.append(f"%{file_touched.strip()}%")

        if time_after:
            norm_after = to_ccf_timestamp(time_after) or time_after
            where_clauses.append("s.updated_at >= ?")
            params.append(norm_after)

        if time_before:
            norm_before = to_ccf_timestamp(time_before) or time_before
            where_clauses.append("s.updated_at <= ?")
            params.append(norm_before)

        with self._connect() as conn:
            if is_wildcard:
                where_sql = (
                    "WHERE " + " AND ".join(where_clauses)
                    if where_clauses
                    else ""
                )
                total_row = conn.execute(
                    f"SELECT COUNT(*) AS cnt FROM conversation_sessions s {where_sql}",
                    tuple(params),
                ).fetchone()
                total_matches = int(total_row["cnt"] or 0)
                rows = conn.execute(
                    f"""
                    SELECT s.*, 0.0 AS rank_score
                    FROM conversation_sessions s
                    {where_sql}
                    ORDER BY
                        CASE WHEN s.curation_status = 'starred' THEN 0 ELSE 1 END,
                        s.updated_at DESC
                    LIMIT ?
                    """,
                    (*params, bounded_limit),
                ).fetchall()
            else:
                match_expr = build_fts_match_expression(q_str)
                if role == "user":
                    match_expr = f"user_text : ({match_expr})"
                elif role == "assistant":
                    match_expr = f"assistant_text : ({match_expr})"

                fts_clauses = ["conversation_fts MATCH ?", *where_clauses]
                fts_where = "WHERE " + " AND ".join(fts_clauses)
                fts_params = [match_expr, *params]

                rows = conn.execute(
                    f"""
                    SELECT s.*,
                           bm25(conversation_fts, 5.0, 10.0, 3.0, 2.0, 1.5) AS rank_score
                    FROM conversation_fts
                    JOIN conversation_sessions s
                      ON s.conversation_id = conversation_fts.conversation_id
                    {fts_where}
                    ORDER BY
                        CASE WHEN s.curation_status = 'starred' THEN 0 ELSE 1 END,
                        rank_score ASC,
                        s.updated_at DESC
                    LIMIT ?
                    """,
                    (*fts_params, bounded_limit),
                ).fetchall()

                if not rows and " AND " in match_expr:
                    or_expr = build_fts_or_expression(q_str)
                    if role == "user":
                        or_expr = f"user_text : ({or_expr})"
                    elif role == "assistant":
                        or_expr = f"assistant_text : ({or_expr})"
                    fts_params[0] = or_expr
                    rows = conn.execute(
                        f"""
                        SELECT s.*,
                               bm25(conversation_fts, 5.0, 10.0, 3.0, 2.0, 1.5) AS rank_score
                        FROM conversation_fts
                        JOIN conversation_sessions s
                          ON s.conversation_id = conversation_fts.conversation_id
                        {fts_where}
                        ORDER BY
                            CASE WHEN s.curation_status = 'starred' THEN 0 ELSE 1 END,
                            rank_score ASC,
                            s.updated_at DESC
                        LIMIT ?
                        """,
                        (*fts_params, bounded_limit),
                    ).fetchall()

                total_row = conn.execute(
                    f"""
                    SELECT COUNT(*) AS cnt
                    FROM conversation_fts
                    JOIN conversation_sessions s
                      ON s.conversation_id = conversation_fts.conversation_id
                    {fts_where}
                    """,
                    tuple(fts_params),
                ).fetchone()
                total_matches = int(total_row["cnt"] or 0)

            hits = [
                self._materialize_hit(
                    conn,
                    row,
                    query_text=q_str if not is_wildcard else "",
                    role_filter=role,
                    fields_mode=fields_mode,
                )
                for row in rows
            ]

            aggs = self._compute_aggregations(conn, where_clauses, params)

        return {
            "query": query,
            "total_matches": total_matches,
            "hits": hits,
            "aggregations": aggs,
        }

    def _materialize_hit(
        self,
        conn: sqlite3.Connection,
        row: sqlite3.Row,
        *,
        query_text: str,
        role_filter: str | None,
        fields_mode: str,
    ) -> dict[str, Any]:
        conv_id = str(row["conversation_id"])
        raw_score = float(row["rank_score"] or 0.0)
        score = round(abs(raw_score), 4) if raw_score != 0.0 else 1.0

        # Find best matching turn for snippet + turn_index
        tokens = [t.lower() for t in _TOKEN_RE.findall(query_text)]
        turn_sql = "SELECT turn_index, role, text, timestamp FROM conversation_turns WHERE conversation_id = ?"
        turn_params: list[Any] = [conv_id]
        if role_filter in {"user", "assistant"}:
            turn_sql += " AND role = ?"
            turn_params.append(role_filter)
        turn_sql += " ORDER BY turn_index ASC"
        turns = conn.execute(turn_sql, tuple(turn_params)).fetchall()

        best_turn_idx = 0
        best_role = "user"
        best_snippet = str(row["summary"] or row["title"] or "")
        if turns:
            best_row = turns[0]
            best_hits = -1
            for t_row in turns:
                text_lower = str(t_row["text"] or "").lower()
                matched = sum(1 for tok in tokens if tok in text_lower) if tokens else 0
                # Prefer user turns on tie
                bonus = 0.5 if t_row["role"] == "user" else 0.0
                if matched + bonus > best_hits:
                    best_hits = matched + bonus
                    best_row = t_row
            best_turn_idx = int(best_row["turn_index"])
            best_role = str(best_row["role"])
            best_snippet = _excerpt_around_tokens(
                str(best_row["text"] or ""), tokens, max_chars=280 if fields_mode == "minimal" else 600
            )

        if fields_mode == "minimal":
            return {
                "conversation_id": conv_id,
                "source_app": str(row["source_app"]),
                "title": str(row["title"]),
                "workspace": str(row["workspace"] or ""),
                "updated_at": str(row["updated_at"]),
                "curation_status": str(row["curation_status"]),
                "turn_index": best_turn_idx,
                "matched_role": best_role,
                "score": score,
                "snippet": best_snippet,
            }

        session_dict = self._row_to_session_dict(row)
        session_dict.update(
            {
                "turn_index": best_turn_idx,
                "matched_role": best_role,
                "score": score,
                "snippet": best_snippet,
            }
        )
        if fields_mode == "full":
            session_dict["turns"] = self._load_turns_for_session(
                conn,
                conversation_id=conv_id,
                archive_path=session_dict["archive_path"],
            )
        return session_dict

    def _compute_aggregations(
        self,
        conn: sqlite3.Connection,
        where_clauses: list[str],
        params: list[Any],
    ) -> dict[str, list[dict[str, Any]]]:
        where_sql = "WHERE " + " AND ".join(where_clauses) if where_clauses else ""
        by_app = conn.execute(
            f"""
            SELECT s.source_app AS key, COUNT(*) AS count
            FROM conversation_sessions s
            {where_sql}
            GROUP BY s.source_app
            ORDER BY count DESC, s.source_app ASC
            """,
            tuple(params),
        ).fetchall()
        by_ws = conn.execute(
            f"""
            SELECT s.workspace AS key, COUNT(*) AS count
            FROM conversation_sessions s
            {where_sql}
            GROUP BY s.workspace
            HAVING s.workspace != ''
            ORDER BY count DESC, s.workspace ASC
            LIMIT 15
            """,
            tuple(params),
        ).fetchall()
        by_status = conn.execute(
            f"""
            SELECT s.curation_status AS key, COUNT(*) AS count
            FROM conversation_sessions s
            {where_sql}
            GROUP BY s.curation_status
            ORDER BY count DESC, s.curation_status ASC
            """,
            tuple(params),
        ).fetchall()
        return {
            "source_app": [
                {"key": str(r["key"]), "count": int(r["count"])} for r in by_app
            ],
            "workspace": [
                {"key": str(r["key"]), "count": int(r["count"])} for r in by_ws
            ],
            "curation_status": [
                {"key": str(r["key"]), "count": int(r["count"])}
                for r in by_status
            ],
        }

    def stats(self) -> dict[str, Any]:
        """Return repository counts, compression savings, and per-source breakdown."""
        if not self.has_tables():
            return {
                "initialized": False,
                "total_conversations": 0,
                "total_turns": 0,
                "compressed_bytes": 0,
                "uncompressed_bytes": 0,
                "raw_source_bytes": 0,
                "compression_ratio": 0.0,
                "by_source_app": [],
                "by_curation_status": {},
                "by_quality_tier": {},
            }

        with self._connect() as conn:
            totals = conn.execute(
                """
                SELECT
                    COUNT(*) AS conv_count,
                    COALESCE(SUM(turn_count), 0) AS turn_count,
                    COALESCE(SUM(compressed_bytes), 0) AS comp_bytes,
                    COALESCE(SUM(uncompressed_bytes), 0) AS uncomp_bytes,
                    COALESCE(SUM(raw_size_bytes), 0) AS raw_bytes,
                    SUM(CASE WHEN ccf_object_id != '' THEN 1 ELSE 0 END) AS ccf_linked_count,
                    MAX(indexed_at) AS last_indexed_at
                FROM conversation_sessions
                """
            ).fetchone()
            by_app_rows = conn.execute(
                """
                SELECT
                    source_app,
                    source_category,
                    COUNT(*) AS conversations,
                    COALESCE(SUM(turn_count), 0) AS turns,
                    COALESCE(SUM(compressed_bytes), 0) AS compressed_bytes,
                    COALESCE(SUM(uncompressed_bytes), 0) AS uncompressed_bytes,
                    MAX(updated_at) AS latest_updated_at
                FROM conversation_sessions
                GROUP BY source_app, source_category
                ORDER BY conversations DESC, source_app ASC
                """
            ).fetchall()
            status_rows = conn.execute(
                """
                SELECT curation_status, COUNT(*) AS count
                FROM conversation_sessions
                GROUP BY curation_status
                """
            ).fetchall()
            tier_rows = conn.execute(
                """
                SELECT quality_tier, COUNT(*) AS count
                FROM conversation_sessions
                GROUP BY quality_tier
                """
            ).fetchall()
            wm_row = conn.execute(
                "SELECT COUNT(*) AS count, MAX(updated_at) AS last_scan_at FROM conversation_ingest_watermarks"
            ).fetchone()

        comp = int(totals["comp_bytes"] or 0)
        uncomp = int(totals["uncomp_bytes"] or 0)
        raw_b = int(totals["raw_bytes"] or 0)
        ratio = round(uncomp / comp, 2) if comp > 0 else 0.0

        return {
            "initialized": True,
            "total_conversations": int(totals["conv_count"] or 0),
            "total_turns": int(totals["turn_count"] or 0),
            "compressed_bytes": comp,
            "uncompressed_bytes": uncomp,
            "raw_source_bytes": raw_b,
            "compression_ratio": ratio,
            "ccf_linked_count": int(totals["ccf_linked_count"] or 0),
            "last_indexed_at": totals["last_indexed_at"],
            "tracked_source_files": int(wm_row["count"] or 0),
            "last_watermark_at": wm_row["last_scan_at"],
            "by_source_app": [
                {
                    "source_app": str(r["source_app"]),
                    "source_category": str(r["source_category"]),
                    "conversations": int(r["conversations"]),
                    "turns": int(r["turns"]),
                    "compressed_bytes": int(r["compressed_bytes"]),
                    "uncompressed_bytes": int(r["uncompressed_bytes"]),
                    "latest_updated_at": r["latest_updated_at"],
                }
                for r in by_app_rows
            ],
            "by_curation_status": {
                str(r["curation_status"]): int(r["count"]) for r in status_rows
            },
            "by_quality_tier": {
                str(r["quality_tier"]): int(r["count"]) for r in tier_rows
            },
        }

    @staticmethod
    def _row_to_session_dict(row: sqlite3.Row) -> dict[str, Any]:
        return {
            "conversation_id": str(row["conversation_id"]),
            "native_id": str(row["native_id"]),
            "source_app": str(row["source_app"]),
            "source_category": str(row["source_category"]),
            "title": str(row["title"]),
            "summary": str(row["summary"] or ""),
            "model": str(row["model"] or ""),
            "workspace": str(row["workspace"] or ""),
            "git_branch": str(row["git_branch"] or ""),
            "project_id": str(row["project_id"] or ""),
            "project_name": str(row["project_name"] or ""),
            "parent_session_id": str(row["parent_session_id"] or ""),
            "started_at": str(row["started_at"] or ""),
            "ended_at": str(row["ended_at"] or ""),
            "updated_at": str(row["updated_at"] or ""),
            "turn_count": int(row["turn_count"] or 0),
            "user_turn_count": int(row["user_turn_count"] or 0),
            "assistant_turn_count": int(row["assistant_turn_count"] or 0),
            "files_touched": json.loads(row["files_touched_json"] or "[]"),
            "tool_names": json.loads(row["tool_names_json"] or "[]"),
            "tags": json.loads(row["tags_json"] or "[]"),
            "raw_locator": str(row["raw_locator"] or ""),
            "raw_size_bytes": int(row["raw_size_bytes"] or 0),
            "archive_path": str(row["archive_path"] or ""),
            "archive_sha256": str(row["archive_sha256"] or ""),
            "compressed_bytes": int(row["compressed_bytes"] or 0),
            "uncompressed_bytes": int(row["uncompressed_bytes"] or 0),
            "content_hash": str(row["content_hash"] or ""),
            "curation_status": str(row["curation_status"] or "active"),
            "quality_tier": str(row["quality_tier"] or "normal"),
            "promoted_vault_path": str(row["promoted_vault_path"] or ""),
            "ccf_object_id": str(row["ccf_object_id"] or ""),
            "source_security_status": str(
                row["source_security_status"] or "allowed"
            ),
            "source_trust_score": float(row["source_trust_score"] or 1.0),
            "redaction_count": int(row["redaction_count"] or 0),
            "extra_metadata": json.loads(row["extra_metadata_json"] or "{}"),
            "indexed_at": str(row["indexed_at"] or ""),
        }

    @staticmethod
    def _row_to_turn_dict(row: sqlite3.Row) -> dict[str, Any]:
        return {
            "turn_index": int(row["turn_index"]),
            "role": str(row["role"]),
            "timestamp": str(row["timestamp"] or ""),
            "model": str(row["model"] or ""),
            "text": str(row["text"] or ""),
            "thinking_summary": str(row["thinking_summary"] or ""),
            "tool_calls": json.loads(row["tool_calls_json"] or "[]"),
            "attachments": json.loads(row["attachments_json"] or "[]"),
            "branch_note": str(row["branch_note"] or ""),
            "native_turn_id": str(row["native_turn_id"] or ""),
        }


def _excerpt_around_tokens(
    text: str,
    tokens: list[str],
    *,
    max_chars: int = 400,
) -> str:
    cleaned = " ".join(str(text or "").split())
    if len(cleaned) <= max_chars:
        return cleaned
    lower = cleaned.lower()
    pos = -1
    for tok in tokens:
        idx = lower.find(tok)
        if idx >= 0:
            pos = idx
            break
    if pos < 0:
        return cleaned[: max_chars - 2].rstrip() + " …"
    half = max_chars // 2
    start = max(0, pos - half)
    end = min(len(cleaned), start + max_chars)
    snippet = cleaned[start:end].strip()
    if start > 0:
        snippet = "… " + snippet
    if end < len(cleaned):
        snippet = snippet + " …"
    return snippet
