"""Web chat export parsers and deduplicating importer (Anthropic Claude & OpenAI ChatGPT).

Supports:
1. Anthropic Claude v1.0 split exports:
   - `CLOD_manifest-*.json` + sibling `conversations-NNN.zip`, `projects-NNN.zip`,
     `light_metadata-NNN.zip`
   - Standalone `conversations-NNN.zip`, `projects-NNN.zip`, or legacy `.zip` / `.json`
   - Strips `injected_prompt_block` (<system-reminder> tool dumps), bulk `tool_result`
     web-scrape payloads, and synthetic 'This block is not supported on your current
     device yet.' stubs.
2. OpenAI ChatGPT exports:
   - `.zip` or directory containing `conversations.json` / `conversations-*.json`
   - Walks the `mapping` DAG from `current_node` to root for chronological active
     turns, recording branched user edits in `branch_note`.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import json
import logging
from pathlib import Path, PurePosixPath
from typing import Any, Iterable, Mapping
import zipfile

from .models import (
    CURATION_STATUS_ACTIVE,
    CURATION_STATUS_STARRED,
    SOURCE_CATEGORY_WEB_EXPORT,
    NormalizedConversation,
    NormalizedTurn,
    strip_provider_artifacts,
    to_ccf_timestamp,
)
from .store import ConversationStore

logger = logging.getLogger(__name__)

_ZIP_SYMLINK_MODE = 0o120000


class ChatExportError(ValueError):
    """Raised when an export archive or file violates safety or format rules."""


@dataclass(frozen=True)
class ChatImportReport:
    """Summary of one web chat export import run."""

    provider: str
    source_paths: tuple[str, ...]
    inserted_count: int = 0
    updated_count: int = 0
    reused_count: int = 0
    skipped_count: int = 0
    projects_loaded: int = 0
    starter_projects_skipped: int = 0
    missing_manifest_files: tuple[dict[str, Any], ...] = field(default_factory=tuple)
    errors: tuple[dict[str, str], ...] = field(default_factory=tuple)
    conversation_ids: tuple[str, ...] = field(default_factory=tuple)

    @property
    def total_processed(self) -> int:
        return self.inserted_count + self.updated_count + self.reused_count

    def to_dict(self) -> dict[str, Any]:
        return {
            "provider": self.provider,
            "source_paths": list(self.source_paths),
            "total_processed": self.total_processed,
            "inserted_count": self.inserted_count,
            "updated_count": self.updated_count,
            "reused_count": self.reused_count,
            "skipped_count": self.skipped_count,
            "projects_loaded": self.projects_loaded,
            "starter_projects_skipped": self.starter_projects_skipped,
            "missing_manifest_files": [dict(m) for m in self.missing_manifest_files],
            "errors": [dict(e) for e in self.errors],
            "conversation_ids": list(self.conversation_ids),
        }


def _validate_zip_member(info: zipfile.ZipInfo) -> str:
    """Reject traversal, absolute paths, and symlink entries in ZIP archives."""
    name = info.filename.replace("\\", "/")
    posix = PurePosixPath(name)
    if posix.is_absolute() or ".." in posix.parts:
        raise ChatExportError(f"Refusing unsafe zip member path: {info.filename!r}")
    mode = (info.external_attr >> 16) & 0o170000
    if mode == _ZIP_SYMLINK_MODE:
        raise ChatExportError(f"Refusing symlink zip member: {info.filename!r}")
    return name


def _read_safe_zip_json(zf: zipfile.ZipFile, member_name: str) -> Any:
    info = zf.getinfo(member_name)
    _validate_zip_member(info)
    with zf.open(info, "r") as handle:
        return json.loads(handle.read().decode("utf-8"))


# ----------------------------------------------------------------------
# Anthropic Claude Web Export Parser (v1.0 Manifest + Split ZIPs + JSON)
# ----------------------------------------------------------------------
def is_claude_manifest_payload(data: Any) -> bool:
    return (
        isinstance(data, Mapping)
        and isinstance(data.get("data_files"), list)
        and any(
            isinstance(item, Mapping)
            and str(item.get("export_url") or "").startswith("https://claude.ai/export/")
            for item in data["data_files"]
        )
    )


def is_claude_conversations_payload(data: Any) -> bool:
    if not isinstance(data, list) or not data:
        return False
    first = data[0]
    return (
        isinstance(first, Mapping)
        and "uuid" in first
        and "chat_messages" in first
        and isinstance(first.get("chat_messages"), list)
    )


def is_chatgpt_conversations_payload(data: Any) -> bool:
    if not isinstance(data, list) or not data:
        return False
    first = data[0]
    return (
        isinstance(first, Mapping)
        and "mapping" in first
        and isinstance(first.get("mapping"), Mapping)
    )


def parse_claude_message_content(msg: Mapping[str, Any]) -> tuple[str, str | None, list[dict[str, Any]], list[dict[str, Any]]]:
    """Extract clean prose, thinking summary, tool calls, and attachments from a Claude turn.

    Explicitly drops:
    - `type == "injected_prompt_block"` (<system-reminder> agent/MCP tool lists)
    - bulk `type == "tool_result"` scraped webpage payloads
    - synthetic 'This block is not supported on your current device yet.' placeholders
    """
    content_blocks = msg.get("content")
    text_parts: list[str] = []
    thinking_parts: list[str] = []
    tool_calls: list[dict[str, Any]] = []

    if isinstance(content_blocks, list) and content_blocks:
        for block in content_blocks:
            if not isinstance(block, Mapping):
                continue
            btype = str(block.get("type") or "")
            if btype == "injected_prompt_block":
                # Drop Anthropic's injected <system-reminder> blocks completely
                continue
            if btype == "text":
                cleaned = strip_provider_artifacts(str(block.get("text") or ""))
                if cleaned:
                    text_parts.append(cleaned)
            elif btype == "thinking":
                summaries = block.get("summaries")
                if isinstance(summaries, list):
                    for s_item in summaries:
                        if isinstance(s_item, Mapping) and s_item.get("summary"):
                            thinking_parts.append(str(s_item["summary"]).strip())
                raw_thinking = str(block.get("thinking") or "").strip()
                if raw_thinking and not block.get("thinking_hidden"):
                    thinking_parts.append(raw_thinking[:600])
            elif btype == "tool_use":
                t_name = str(block.get("name") or "tool")
                t_input = block.get("input")
                compact_input: dict[str, Any] = {"name": t_name}
                if isinstance(t_input, Mapping):
                    for key in ("url", "query", "path", "command", "prompt", "title"):
                        if key in t_input and isinstance(t_input[key], (str, int, float)):
                            compact_input[key] = str(t_input[key])[:240]
                tool_calls.append(compact_input)
            elif btype == "tool_result":
                # Preserve only citation metadata (title + url), never the 25KB scraped text
                tr_content = block.get("content")
                if isinstance(tr_content, list):
                    for item in tr_content:
                        if isinstance(item, Mapping) and item.get("url"):
                            tool_calls.append(
                                {
                                    "name": str(block.get("name") or "tool_result"),
                                    "url": str(item.get("url"))[:240],
                                    "title": str(item.get("title") or "")[:140],
                                }
                            )
    if not text_parts:
        fallback = strip_provider_artifacts(str(msg.get("text") or ""))
        if fallback:
            text_parts.append(fallback)

    attachments_out: list[dict[str, Any]] = []
    for key in ("attachments", "files"):
        items = msg.get(key)
        if not isinstance(items, list):
            continue
        for item in items:
            if not isinstance(item, Mapping):
                continue
            file_name = str(
                item.get("file_name") or item.get("filename") or item.get("name") or ""
            )
            extracted = str(item.get("extracted_content") or item.get("content") or "").strip()
            att_entry: dict[str, Any] = {"file_name": file_name}
            if item.get("file_type"):
                att_entry["file_type"] = str(item["file_type"])
            if extracted:
                att_entry["excerpt"] = extracted[:1000]
                # Include compact attachment text in the turn if user sent only a file
                if len("\n\n".join(text_parts)) < 2000:
                    text_parts.append(f"[Attachment: {file_name or 'file'}]\n{extracted[:2000]}")
            attachments_out.append(att_entry)

    clean_text = "\n\n".join(part for part in text_parts if part).strip()
    thinking_summary = " | ".join(dict.fromkeys(p for p in thinking_parts if p)) or None
    return clean_text, thinking_summary, tool_calls, attachments_out


def parse_claude_conversation_dict(
    item: Mapping[str, Any],
    *,
    raw_locator: str = "",
    raw_size_bytes: int = 0,
    projects_by_id: Mapping[str, Mapping[str, Any]] | None = None,
) -> NormalizedConversation | None:
    """Convert one Claude conversation dict into a NormalizedConversation."""
    conv_uuid = str(item.get("uuid") or "").strip()
    if not conv_uuid:
        return None
    title = str(item.get("name") or "").strip() or f"Claude Chat {conv_uuid[:8]}"
    summary = str(item.get("summary") or "").strip() or None
    created_at = to_ccf_timestamp(item.get("created_at"))
    updated_at = to_ccf_timestamp(item.get("updated_at")) or created_at
    model = str(item.get("model") or "").strip() or None

    project_uuid = str(item.get("project_uuid") or "").strip() or None
    project_name: str | None = None
    if project_uuid and projects_by_id and project_uuid in projects_by_id:
        project_name = str(projects_by_id[project_uuid].get("name") or "").strip() or None

    raw_messages = item.get("chat_messages")
    if not isinstance(raw_messages, list):
        raw_messages = []

    turns: list[NormalizedTurn] = []
    tool_names_seen: dict[str, None] = {}
    for msg in raw_messages:
        if not isinstance(msg, Mapping):
            continue
        sender = str(msg.get("sender") or "").strip().lower()
        role = "user" if sender in {"human", "user"} else "assistant"
        text, thinking_summary, tool_calls, attachments = parse_claude_message_content(msg)
        if not text and not thinking_summary and not tool_calls:
            continue
        for tc in tool_calls:
            if tc.get("name"):
                tool_names_seen[str(tc["name"])] = None
        msg_ts = to_ccf_timestamp(msg.get("created_at") or msg.get("updated_at"))
        turns.append(
            NormalizedTurn(
                turn_index=len(turns),
                role=role,
                text=text,
                timestamp=msg_ts,
                model=model if role == "assistant" else None,
                thinking_summary=thinking_summary,
                tool_calls=tuple(tool_calls),
                attachments=tuple(attachments),
                native_turn_id=str(msg.get("uuid") or "") or None,
            )
        )

    started = turns[0].timestamp if turns and turns[0].timestamp else created_at
    ended = turns[-1].timestamp if turns and turns[-1].timestamp else updated_at
    return NormalizedConversation(
        native_id=conv_uuid,
        source_app="claude_web",
        source_category=SOURCE_CATEGORY_WEB_EXPORT,
        title=title,
        summary=summary,
        model=model,
        project_id=project_uuid,
        project_name=project_name,
        started_at=started,
        ended_at=ended,
        updated_at=updated_at or ended or started,
        turns=tuple(turns),
        tool_names=tuple(tool_names_seen.keys()),
        tags=("claude_web", *([f"project:{project_name}"] if project_name else [])),
        raw_locator=raw_locator,
        raw_size_bytes=raw_size_bytes,
    )


def _parse_claude_project_dict(
    proj: Mapping[str, Any],
    *,
    raw_locator: str = "",
) -> NormalizedConversation | None:
    """Convert a non-starter Claude Project with custom docs/prompt into a searchable conversation."""
    if bool(proj.get("is_starter_project")):
        return None
    proj_uuid = str(proj.get("uuid") or "").strip()
    if not proj_uuid:
        return None
    name = str(proj.get("name") or "").strip() or f"Claude Project {proj_uuid[:8]}"
    description = str(proj.get("description") or "").strip()
    prompt_template = str(proj.get("prompt_template") or "").strip()
    docs = proj.get("docs") if isinstance(proj.get("docs"), list) else []
    if not description and not prompt_template and not docs:
        return None

    turns: list[NormalizedTurn] = []
    created_at = to_ccf_timestamp(proj.get("created_at"))
    updated_at = to_ccf_timestamp(proj.get("updated_at")) or created_at
    if description or prompt_template:
        parts = []
        if description:
            parts.append(f"Project Description:\n{description}")
        if prompt_template:
            parts.append(f"Project Instructions / Prompt Template:\n{prompt_template}")
        turns.append(
            NormalizedTurn(
                turn_index=len(turns),
                role="user",
                text="\n\n".join(parts),
                timestamp=created_at,
                native_turn_id=f"{proj_uuid}:meta",
            )
        )
    files_touched: list[str] = []
    for doc in docs:
        if not isinstance(doc, Mapping):
            continue
        filename = str(doc.get("filename") or "document").strip()
        content = str(doc.get("content") or "").strip()
        if not content:
            continue
        files_touched.append(filename)
        turns.append(
            NormalizedTurn(
                turn_index=len(turns),
                role="assistant",
                text=f"# {filename}\n\n{content}",
                timestamp=to_ccf_timestamp(doc.get("created_at")) or updated_at,
                native_turn_id=str(doc.get("uuid") or "") or None,
            )
        )
    if not turns:
        return None
    return NormalizedConversation(
        native_id=f"project:{proj_uuid}",
        source_app="claude_web",
        source_category=SOURCE_CATEGORY_WEB_EXPORT,
        title=f"[Project] {name}",
        summary=description or None,
        project_id=proj_uuid,
        project_name=name,
        started_at=created_at,
        ended_at=updated_at,
        updated_at=updated_at,
        turns=tuple(turns),
        files_touched=tuple(files_touched),
        tags=("claude_web", "claude_project", f"project:{name}"),
        raw_locator=raw_locator,
    )


# ----------------------------------------------------------------------
# OpenAI ChatGPT Web Export Parser (DAG Mapping Walker)
# ----------------------------------------------------------------------
def parse_chatgpt_conversation_dict(
    item: Mapping[str, Any],
    *,
    raw_locator: str = "",
    raw_size_bytes: int = 0,
) -> NormalizedConversation | None:
    """Convert one OpenAI ChatGPT export conversation object into a NormalizedConversation."""
    conv_id = str(item.get("conversation_id") or item.get("id") or "").strip()
    mapping = item.get("mapping")
    if not conv_id or not isinstance(mapping, Mapping):
        return None

    title = str(item.get("title") or "").strip() or f"ChatGPT {conv_id[:8]}"
    created_at = to_ccf_timestamp(item.get("create_time"))
    updated_at = to_ccf_timestamp(item.get("update_time")) or created_at
    default_model = str(item.get("default_model_slug") or "").strip() or None
    gizmo_id = str(item.get("gizmo_id") or "").strip() or None

    # Reconstruct active branch by walking backwards from current_node to root
    current_node = str(item.get("current_node") or "").strip()
    if not current_node or current_node not in mapping:
        # Fallback: pick leaf node with latest create_time
        leaves = [
            node_id
            for node_id, node in mapping.items()
            if isinstance(node, Mapping) and not (node.get("children") or [])
        ]
        current_node = leaves[-1] if leaves else next(iter(mapping), "")

    active_path_ids: list[str] = []
    visited: set[str] = set()
    cursor = current_node
    while cursor and cursor in mapping and cursor not in visited:
        visited.add(cursor)
        active_path_ids.append(cursor)
        parent = mapping[cursor].get("parent") if isinstance(mapping[cursor], Mapping) else None
        cursor = str(parent) if parent else ""
    active_path_ids.reverse()

    turns: list[NormalizedTurn] = []
    tool_names_seen: dict[str, None] = {}
    models_seen: list[str] = [default_model] if default_model else []
    pending_thinking: list[str] = []
    for node_id in active_path_ids:
        node = mapping.get(node_id)
        if not isinstance(node, Mapping):
            continue
        msg = node.get("message")
        if not isinstance(msg, Mapping):
            continue
        author = msg.get("author") if isinstance(msg.get("author"), Mapping) else {}
        role_raw = str(author.get("role") or "").strip().lower()
        msg_meta = msg.get("metadata") if isinstance(msg.get("metadata"), Mapping) else {}

        # Skip hidden system scaffolding
        if bool(msg_meta.get("is_visually_hidden_from_conversation")):
            continue
        if role_raw == "system":
            # Only keep custom user instructions if explicitly marked
            if not msg_meta.get("is_user_system_message"):
                continue
            role = "system_note"
        elif role_raw == "user":
            role = "user"
        elif role_raw == "assistant":
            role = "assistant"
        elif role_raw == "tool":
            t_name = str(author.get("name") or "tool")
            tool_names_seen[t_name] = None
            continue
        else:
            continue

        content_obj = msg.get("content") if isinstance(msg.get("content"), Mapping) else {}
        ctype = str(content_obj.get("content_type") or "text")
        if ctype == "thoughts":
            thoughts_list = content_obj.get("thoughts")
            if isinstance(thoughts_list, list):
                for th in thoughts_list:
                    if not isinstance(th, Mapping):
                        continue
                    th_summary = str(th.get("summary") or "").strip()
                    th_content = str(th.get("content") or "").strip()
                    if th_summary and th_content:
                        pending_thinking.append(f"{th_summary}: {th_content[:260]}")
                    elif th_summary:
                        pending_thinking.append(th_summary)
                    elif th_content:
                        pending_thinking.append(th_content[:260])
            continue
        if ctype in {
            "reasoning_recap",
            "code",
            "execution_output",
            "system_error",
            "tether_browsing_display",
        }:
            if ctype == "code" and role == "assistant":
                recipient = str(msg.get("recipient") or "")
                if recipient and recipient != "all":
                    tool_names_seen[recipient] = None
                    continue
            else:
                continue
        parts = content_obj.get("parts")
        text_chunks: list[str] = []
        attachments: list[dict[str, Any]] = []
        if isinstance(parts, list):
            for part in parts:
                if isinstance(part, str):
                    if part.strip():
                        text_chunks.append(part.strip())
                elif isinstance(part, Mapping):
                    pt = str(part.get("content_type") or "")
                    if pt == "audio_transcription" and part.get("text"):
                        text_chunks.append(str(part["text"]).strip())
                    elif part.get("text") and isinstance(part.get("text"), str):
                        text_chunks.append(part["text"].strip())
                    elif part.get("asset_pointer") or part.get("name"):
                        attachments.append(
                            {
                                "name": str(part.get("name") or part.get("asset_pointer") or "asset"),
                                "content_type": pt or "asset",
                            }
                        )
        elif isinstance(content_obj.get("text"), str):
            text_chunks.append(content_obj["text"].strip())

        text = "\n\n".join(c for c in text_chunks if c).strip()
        if not text:
            continue

        model_slug = str(msg_meta.get("model_slug") or default_model or "").strip() or None
        if model_slug and model_slug not in models_seen:
            models_seen.append(model_slug)

        # Check if parent had sibling branches (user edited prompt / regenerated response)
        branch_note: str | None = None
        parent_id = str(node.get("parent") or "")
        if parent_id and isinstance(mapping.get(parent_id), Mapping):
            siblings = mapping[parent_id].get("children")
            if isinstance(siblings, list) and len(siblings) > 1:
                idx = siblings.index(node_id) + 1 if node_id in siblings else 1
                branch_note = f"branch {idx}/{len(siblings)}"

        thinking_summary: str | None = None
        if role == "assistant" and pending_thinking:
            thinking_summary = " | ".join(dict.fromkeys(pending_thinking))
            pending_thinking.clear()

        turns.append(
            NormalizedTurn(
                turn_index=len(turns),
                role=role,
                text=text,
                timestamp=to_ccf_timestamp(msg.get("create_time") or msg.get("update_time")),
                model=model_slug if role == "assistant" else None,
                thinking_summary=thinking_summary,
                attachments=tuple(attachments),
                branch_note=branch_note,
                native_turn_id=str(msg.get("id") or node_id),
            )
        )

    started = turns[0].timestamp if turns and turns[0].timestamp else created_at
    ended = turns[-1].timestamp if turns and turns[-1].timestamp else updated_at
    resolved_model = models_seen[-1] if models_seen else default_model
    is_starred = bool(item.get("is_starred"))
    tags = ["chatgpt"]
    if gizmo_id:
        tags.append(f"gizmo:{gizmo_id}")
    if is_starred:
        tags.append("starred")

    return NormalizedConversation(
        native_id=conv_id,
        source_app="chatgpt",
        source_category=SOURCE_CATEGORY_WEB_EXPORT,
        title=title,
        model=resolved_model,
        started_at=started,
        ended_at=ended,
        updated_at=updated_at or ended or started,
        turns=tuple(turns),
        tool_names=tuple(tool_names_seen.keys()),
        tags=tuple(tags),
        raw_locator=raw_locator,
        raw_size_bytes=raw_size_bytes,
        curation_status=CURATION_STATUS_STARRED if is_starred else CURATION_STATUS_ACTIVE,
    )


# ----------------------------------------------------------------------
# Unified Web Export Importer (Auto-detection + Multi-File Coordination)
# ----------------------------------------------------------------------
class WebChatExportImporter:
    """Import Anthropic Claude and OpenAI ChatGPT exports into ConversationStore."""

    def __init__(self, store: ConversationStore | None = None) -> None:
        self.store = store or ConversationStore()

    def import_paths(
        self,
        paths: Iterable[str | Path],
        *,
        provider: str = "auto",
    ) -> ChatImportReport:
        resolved_paths: list[Path] = []
        for raw_p in paths:
            p = Path(raw_p).expanduser()
            if p.is_symlink():
                raise ChatExportError(f"Refusing symlink export path: {p}")
            if not p.exists():
                raise FileNotFoundError(f"Export path does not exist: {p}")
            resolved_paths.append(p.resolve())

        if not resolved_paths:
            raise ChatExportError("At least one export path is required")

        # Expand directories and manifest references
        candidate_files: list[Path] = []
        missing_manifest_files: list[dict[str, Any]] = []
        detected_provider = provider.lower().strip() if provider else "auto"

        for p in resolved_paths:
            if p.is_dir():
                for child in sorted(p.iterdir()):
                    if child.is_file() and not child.is_symlink():
                        if child.suffix.lower() in {".json", ".zip"}:
                            candidate_files.append(child)
            elif p.is_file():
                candidate_files.append(p)

        # Inspect any CLOD_manifest-*.json first
        expanded_files: list[Path] = []
        seen_paths: set[Path] = set()
        for fpath in candidate_files:
            if fpath.suffix.lower() == ".json" and fpath.stat().st_size < 256_000:
                try:
                    data = json.loads(fpath.read_text(encoding="utf-8"))
                except Exception:
                    data = None
                if is_claude_manifest_payload(data):
                    if detected_provider == "auto":
                        detected_provider = "claude_web"
                    for item in sorted(
                        data.get("data_files", []),
                        key=lambda d: (int(d.get("batch_index", 0)), int(d.get("part", 0))),
                    ):
                        if not isinstance(item, Mapping):
                            continue
                        fname = str(item.get("filename") or "").strip()
                        if not fname or "/" in fname or "\\" in fname or ".." in fname:
                            continue
                        sibling = fpath.parent / fname
                        if sibling.is_file() and not sibling.is_symlink():
                            if sibling not in seen_paths:
                                expanded_files.append(sibling)
                                seen_paths.add(sibling)
                        else:
                            missing_manifest_files.append(
                                {
                                    "filename": fname,
                                    "category": str(item.get("category") or ""),
                                    "part": int(item.get("part") or 0),
                                    "export_url": str(item.get("export_url") or ""),
                                }
                            )
                    continue
            if fpath not in seen_paths:
                expanded_files.append(fpath)
                seen_paths.add(fpath)

        # Two-pass processing: load Claude projects first so conversations link to project names
        projects_by_id: dict[str, dict[str, Any]] = {}
        project_conversations: list[NormalizedConversation] = []
        starter_skipped = 0
        errors: list[dict[str, str]] = []
        parsed_conversations: list[NormalizedConversation] = []

        for fpath in expanded_files:
            try:
                if fpath.suffix.lower() == ".zip":
                    prov = self._parse_zip_archive(
                        fpath,
                        provider_hint=detected_provider,
                        projects_by_id=projects_by_id,
                        project_conversations=project_conversations,
                        parsed_conversations=parsed_conversations,
                        errors=errors,
                    )
                    if prov and detected_provider == "auto":
                        detected_provider = prov
                elif fpath.suffix.lower() == ".json":
                    prov, st_skip = self._parse_json_file(
                        fpath,
                        provider_hint=detected_provider,
                        projects_by_id=projects_by_id,
                        project_conversations=project_conversations,
                        parsed_conversations=parsed_conversations,
                    )
                    starter_skipped += st_skip
                    if prov and detected_provider == "auto":
                        detected_provider = prov
            except Exception as exc:
                errors.append({"path": str(fpath), "error": f"{type(exc).__name__}: {exc}"})

        # Count starter projects skipped inside ZIPs
        starter_skipped += sum(
            1 for p in projects_by_id.values() if bool(p.get("is_starter_project"))
        )

        # Attach project_name to any Claude conversations that referenced project_uuid
        final_conversations: list[NormalizedConversation] = [
            *project_conversations,
            *parsed_conversations,
        ]

        inserted = 0
        updated = 0
        reused = 0
        skipped = 0
        conv_ids: list[str] = []

        for conv in final_conversations:
            if not conv.turns:
                skipped += 1
                continue
            res = self.store.upsert_conversation(conv)
            conv_ids.append(res.conversation_id)
            if res.status == "inserted":
                inserted += 1
            elif res.status == "updated":
                updated += 1
            else:
                reused += 1

        return ChatImportReport(
            provider=detected_provider if detected_provider != "auto" else "unknown",
            source_paths=tuple(str(p) for p in resolved_paths),
            inserted_count=inserted,
            updated_count=updated,
            reused_count=reused,
            skipped_count=skipped,
            projects_loaded=len(projects_by_id) - starter_skipped,
            starter_projects_skipped=starter_skipped,
            missing_manifest_files=tuple(missing_manifest_files),
            errors=tuple(errors),
            conversation_ids=tuple(conv_ids),
        )

    def _parse_zip_archive(
        self,
        zip_path: Path,
        *,
        provider_hint: str,
        projects_by_id: dict[str, dict[str, Any]],
        project_conversations: list[NormalizedConversation],
        parsed_conversations: list[NormalizedConversation],
        errors: list[dict[str, str]],
    ) -> str | None:
        detected: str | None = None
        zip_size = zip_path.stat().st_size
        with zipfile.ZipFile(zip_path, "r") as zf:
            members = [_validate_zip_member(info) for info in zf.infolist() if not info.is_dir()]

            # Pass 1: Claude projects (projects/*.json or projects.json)
            for name in sorted(members):
                if name == "projects.json" or (
                    name.startswith("projects/") and name.endswith(".json")
                ):
                    try:
                        payload = _read_safe_zip_json(zf, name)
                        detected = "claude_web"
                        items = payload if isinstance(payload, list) else [payload]
                        for item in items:
                            if isinstance(item, Mapping) and item.get("uuid"):
                                projects_by_id[str(item["uuid"])] = dict(item)
                                proj_conv = _parse_claude_project_dict(
                                    item,
                                    raw_locator=f"{zip_path.as_uri()}#{name}",
                                )
                                if proj_conv is not None:
                                    project_conversations.append(proj_conv)
                    except Exception as exc:
                        errors.append(
                            {
                                "path": f"{zip_path}:{name}",
                                "error": f"{type(exc).__name__}: {exc}",
                            }
                        )

            # Pass 2: Conversations (conversations.json or conversations-*.json)
            for name in sorted(members):
                base = PurePosixPath(name).name
                if base == "conversations.json" or (
                    base.startswith("conversations-") and base.endswith(".json")
                ):
                    try:
                        payload = _read_safe_zip_json(zf, name)
                        prov = self._ingest_conversations_list(
                            payload,
                            raw_locator=f"{zip_path.as_uri()}#{name}",
                            raw_size_bytes=zip_size,
                            provider_hint=provider_hint,
                            projects_by_id=projects_by_id,
                            parsed_conversations=parsed_conversations,
                        )
                        if prov:
                            detected = prov
                    except Exception as exc:
                        errors.append(
                            {
                                "path": f"{zip_path}:{name}",
                                "error": f"{type(exc).__name__}: {exc}",
                            }
                        )
        return detected

    def _parse_json_file(
        self,
        json_path: Path,
        *,
        provider_hint: str,
        projects_by_id: dict[str, dict[str, Any]],
        project_conversations: list[NormalizedConversation],
        parsed_conversations: list[NormalizedConversation],
    ) -> tuple[str | None, int]:
        payload = json.loads(json_path.read_text(encoding="utf-8"))
        size_bytes = json_path.stat().st_size
        locator = json_path.as_uri()
        starter_skipped = 0

        if isinstance(payload, Mapping) and "uuid" in payload and "docs" in payload:
            projects_by_id[str(payload["uuid"])] = dict(payload)
            if bool(payload.get("is_starter_project")):
                starter_skipped += 1
            else:
                proj_conv = _parse_claude_project_dict(payload, raw_locator=locator)
                if proj_conv is not None:
                    project_conversations.append(proj_conv)
            return "claude_web", starter_skipped

        prov = self._ingest_conversations_list(
            payload,
            raw_locator=locator,
            raw_size_bytes=size_bytes,
            provider_hint=provider_hint,
            projects_by_id=projects_by_id,
            parsed_conversations=parsed_conversations,
        )
        return prov, starter_skipped

    def _ingest_conversations_list(
        self,
        payload: Any,
        *,
        raw_locator: str,
        raw_size_bytes: int,
        provider_hint: str,
        projects_by_id: Mapping[str, Mapping[str, Any]],
        parsed_conversations: list[NormalizedConversation],
    ) -> str | None:
        if not isinstance(payload, list):
            return None
        if provider_hint in {"chatgpt", "openai"} or is_chatgpt_conversations_payload(payload):
            for item in payload:
                if isinstance(item, Mapping):
                    conv = parse_chatgpt_conversation_dict(
                        item,
                        raw_locator=raw_locator,
                        raw_size_bytes=raw_size_bytes,
                    )
                    if conv is not None:
                        parsed_conversations.append(conv)
            return "chatgpt"

        if provider_hint in {"claude", "claude_web", "anthropic"} or is_claude_conversations_payload(payload):
            for item in payload:
                if isinstance(item, Mapping):
                    conv = parse_claude_conversation_dict(
                        item,
                        raw_locator=raw_locator,
                        raw_size_bytes=raw_size_bytes,
                        projects_by_id=projects_by_id,
                    )
                    if conv is not None:
                        parsed_conversations.append(conv)
            return "claude_web"

        return None
