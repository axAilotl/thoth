"""Promote and distill conversations into Obsidian vault artifacts with CCF 0.3.0 lineage."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import re
from typing import Any

from core.ccf_metadata import open_metadata_service
from core.config import Config, config as default_config
from core.path_layout import PathLayout, build_path_layout
from core.wiki_io import render_frontmatter

from .models import CURATION_STATUS_PROMOTED, utc_now_ccf
from .store import ConversationStore

_SAFE_SLUG_RE = re.compile(r"[^A-Za-z0-9._-]+")


def _slugify(title: str, fallback: str) -> str:
    cleaned = _SAFE_SLUG_RE.sub("-", title.strip()).strip("-._")
    return (cleaned[:80] if cleaned else fallback).lower()


@dataclass(frozen=True)
class PromotionResult:
    """Result of promoting a conversation into knowledge_vault/."""

    conversation_id: str
    vault_path: str
    relative_vault_path: str
    mode: str
    note_ccf_id: str | None
    conversation_ccf_id: str | None
    link_ccf_id: str | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "conversation_id": self.conversation_id,
            "vault_path": self.vault_path,
            "relative_vault_path": self.relative_vault_path,
            "mode": self.mode,
            "note_ccf_id": self.note_ccf_id,
            "conversation_ccf_id": self.conversation_ccf_id,
            "link_ccf_id": self.link_ccf_id,
        }


def promote_conversation_to_vault(
    conversation_id: str,
    *,
    mode: str = "note",
    custom_title: str | None = None,
    store: ConversationStore | None = None,
    runtime_config: Config | None = None,
    layout: PathLayout | None = None,
    ccf_service: Any | None = None,
) -> PromotionResult:
    """Materialize a conversation into knowledge_vault/ and record CCF 0.3.0 derived_from lineage.

    Modes:
    - `note`: Curated thread note under `knowledge_vault/threads/` with key user prompts,
      assistant decisions, and metadata.
    - `process`: Process/playbook artifact under `knowledge_vault/library/` highlighting
      extracted user prompts, workflow steps, and decisions.
    - `raw-thread`: Full turn-by-turn transcript under `knowledge_vault/threads/`.
    """
    valid_modes = {"note", "process", "raw-thread"}
    if mode not in valid_modes:
        raise ValueError(f"Invalid promotion mode {mode!r}; expected one of {sorted(valid_modes)}")

    cfg = runtime_config or default_config
    resolved_layout = layout or (store.layout if store and store.layout else build_path_layout(cfg))
    conv_store = store or ConversationStore(cfg, layout=resolved_layout, ccf_service=ccf_service)

    session = conv_store.get_conversation(conversation_id, include_turns=True)
    if session is None:
        raise KeyError(f"Conversation not found: {conversation_id}")

    title = (custom_title or session.get("title") or session["native_id"]).strip()
    source_app = str(session.get("source_app") or "chat")
    native_id = str(session.get("native_id") or "")
    turns: list[dict[str, Any]] = session.get("turns") or []

    target_subdir = "library" if mode == "process" else "threads"
    target_dir = resolved_layout.vault_root / target_subdir
    target_dir.mkdir(parents=True, exist_ok=True)

    slug = _slugify(title, native_id[:12] or "chat")
    short_id = _SAFE_SLUG_RE.sub("", native_id)[:10] or "conv"
    filename = f"{source_app}_{short_id}_{slug}.md"
    target_path = target_dir / filename
    rel_vault_path = target_path.relative_to(resolved_layout.vault_root).as_posix()

    frontmatter: dict[str, Any] = {
        "title": title,
        "source_type": "conversation",
        "source_app": source_app,
        "conversation_id": session["conversation_id"],
        "native_id": native_id,
        "promotion_mode": mode,
        "created_at": session.get("started_at") or session.get("updated_at") or utc_now_ccf(),
        "updated_at": session.get("updated_at") or utc_now_ccf(),
        "tags": list(
            dict.fromkeys(
                [
                    "conversation",
                    source_app,
                    f"mode/{mode}",
                    *(session.get("tags") or []),
                ]
            )
        ),
    }
    if session.get("model"):
        frontmatter["model"] = session["model"]
    if session.get("workspace"):
        frontmatter["workspace"] = session["workspace"]
    if session.get("git_branch"):
        frontmatter["git_branch"] = session["git_branch"]
    if session.get("project_name"):
        frontmatter["project_name"] = session["project_name"]
    if session.get("ccf_object_id"):
        frontmatter["source_ccf_id"] = session["ccf_object_id"]

    body_lines: list[str] = [f"# {title}", ""]
    meta_summary = [
        f"- **Source:** `{source_app}` (`{session['conversation_id']}`)",
    ]
    if session.get("model"):
        meta_summary.append(f"- **Model:** `{session['model']}`")
    if session.get("workspace"):
        meta_summary.append(f"- **Workspace:** `{session['workspace']}`")
    if session.get("project_name"):
        meta_summary.append(f"- **Project:** {session['project_name']}")
    if session.get("files_touched"):
        files_str = ", ".join(f"`{f}`" for f in session["files_touched"][:15])
        meta_summary.append(f"- **Files Touched:** {files_str}")
    body_lines.extend(meta_summary)
    body_lines.append("")

    if mode == "process":
        body_lines.append("## Key Prompts & Direction")
        body_lines.append("")
        user_turns = [t for t in turns if t.get("role") == "user" and str(t.get("text") or "").strip()]
        for ut in user_turns:
            body_lines.append(f"### Turn {ut['turn_index'] + 1}")
            body_lines.append(str(ut["text"]).strip())
            body_lines.append("")
        body_lines.append("## Decisions & Synthesis")
        body_lines.append("")
        asst_turns = [t for t in turns if t.get("role") == "assistant" and str(t.get("text") or "").strip()]
        for at in asst_turns[-5:]:
            body_lines.append(f"### Response (Turn {at['turn_index'] + 1})")
            if at.get("thinking_summary"):
                body_lines.append(f"> *Reasoning:* {at['thinking_summary']}")
                body_lines.append("")
            body_lines.append(str(at["text"]).strip())
            body_lines.append("")
    else:
        body_lines.append("## Conversation")
        body_lines.append("")
        for t in turns:
            role_label = "User" if t.get("role") == "user" else "Assistant"
            ts_suffix = f" ({t['timestamp']})" if t.get("timestamp") else ""
            body_lines.append(f"### {role_label} — Turn {int(t.get('turn_index', 0)) + 1}{ts_suffix}")
            if t.get("thinking_summary"):
                body_lines.append(f"> *Thinking:* {t['thinking_summary']}")
                body_lines.append("")
            text = str(t.get("text") or "").strip()
            if text:
                body_lines.append(text)
                body_lines.append("")
            if t.get("tool_calls"):
                tc_names = ", ".join(
                    str(tc.get("name") or "tool") for tc in t["tool_calls"] if isinstance(tc, dict)
                )
                if tc_names:
                    body_lines.append(f"*Tools used: `{tc_names}`*")
                    body_lines.append("")

    # Write initial file, then register in CCF 0.3.0 and stamp ccf_id in frontmatter
    content = render_frontmatter(frontmatter) + "\n" + "\n".join(body_lines).rstrip() + "\n"
    target_path.write_text(content, encoding="utf-8")

    service = ccf_service or conv_store._resolve_ccf_service()
    note_ccf_id: str | None = None
    conv_ccf_id: str | None = session.get("ccf_object_id") or None
    link_ccf_id: str | None = None

    if service is not None:
        try:
            conv_rec = service.record_conversation(
                conversation_id=session["conversation_id"],
                native_id=native_id,
                source_app=source_app,
                source_category=session.get("source_category", "local_harness"),
                title=title,
                model=session.get("model") or None,
                workspace=session.get("workspace") or None,
                git_branch=session.get("git_branch") or None,
                project_name=session.get("project_name") or None,
                started_at=session.get("started_at") or None,
                ended_at=session.get("ended_at") or None,
                turn_count=int(session.get("turn_count") or len(turns)),
                user_turn_count=int(session.get("user_turn_count") or 0),
                assistant_turn_count=int(session.get("assistant_turn_count") or 0),
                archive_path=session.get("archive_path") or None,
                archive_sha256=session.get("archive_sha256") or None,
                curation_status=CURATION_STATUS_PROMOTED,
                quality_tier=session.get("quality_tier", "normal"),
                files_touched=session.get("files_touched") or (),
                tool_names=session.get("tool_names") or (),
            )
            conv_ccf_id = str(conv_rec.get("id") or "") or conv_ccf_id
            note_rec = service.record_file(
                target_path,
                artifact_id=f"promoted:{session['conversation_id']}",
                artifact_type="note",
            )
            note_ccf_id = str(note_rec.get("id") or "") or None
            if note_ccf_id:
                frontmatter["ccf_id"] = note_ccf_id
                content = render_frontmatter(frontmatter) + "\n" + "\n".join(body_lines).rstrip() + "\n"
                target_path.write_text(content, encoding="utf-8")
                note_rec = service.record_file(
                    target_path,
                    artifact_id=f"promoted:{session['conversation_id']}",
                    artifact_type="note",
                )
            if note_rec and conv_rec:
                link_rec = service.link(note_rec, "derived_from", conv_rec)
                link_ccf_id = str(link_rec.get("id") or "") or None
        except Exception as exc:
            service.report_problem("promote_conversation", session["conversation_id"], exc, path=target_path)

    conv_store.set_curation_status(
        session["conversation_id"],
        CURATION_STATUS_PROMOTED,
        promoted_vault_path=rel_vault_path,
    )

    return PromotionResult(
        conversation_id=session["conversation_id"],
        vault_path=str(target_path),
        relative_vault_path=rel_vault_path,
        mode=mode,
        note_ccf_id=note_ccf_id,
        conversation_ccf_id=conv_ccf_id,
        link_ccf_id=link_ccf_id,
    )


def mine_conversation_prompts(
    store: ConversationStore | None = None,
    *,
    limit: int = 30,
) -> dict[str, Any]:
    """Mine repeated rituals and explicit prompt blocks from non-ignored user turns."""
    from core.prompt_index import identify_prompt

    conv_store = store or ConversationStore(read_only=True)
    if not conv_store.has_tables():
        return {"explicit_prompts": [], "repeated_rituals": []}

    explicit: list[dict[str, Any]] = []
    first_turn_counts: dict[str, dict[str, Any]] = {}
    with conv_store._connect() as conn:
        rows = conn.execute(
            """
            SELECT t.conversation_id, t.turn_index, t.text, t.timestamp,
                   s.title, s.source_app, s.workspace, s.curation_status
            FROM conversation_turns t
            JOIN conversation_sessions s
              ON s.conversation_id = t.conversation_id
            WHERE t.role = 'user'
              AND s.curation_status != 'ignored'
              AND s.quality_tier != 'low_signal'
              AND s.source_security_status IN ('allowed', 'override_approved')
            ORDER BY s.updated_at DESC, t.turn_index ASC
            """
        ).fetchall()

    for r in rows:
        text = str(r["text"] or "").strip()
        if len(text) < 20:
            continue
        match = identify_prompt(text, social=False)
        if match is not None and len(explicit) < limit:
            explicit.append(
                {
                    "conversation_id": str(r["conversation_id"]),
                    "turn_index": int(r["turn_index"]),
                    "source_app": str(r["source_app"]),
                    "title": str(r["title"]),
                    "workspace": str(r["workspace"] or ""),
                    "kind": match["kind"],
                    "reason": match["reason"],
                    "excerpt": " ".join(text.split())[:280],
                }
            )
        if int(r["turn_index"]) <= 2:
            norm_key = " ".join(text.lower().split())[:140]
            bucket = first_turn_counts.get(norm_key)
            if bucket is None:
                first_turn_counts[norm_key] = {
                    "prompt": " ".join(text.split())[:220],
                    "count": 1,
                    "sample_conversation_id": str(r["conversation_id"]),
                    "source_apps": [str(r["source_app"])],
                }
            else:
                bucket["count"] += 1
                if str(r["source_app"]) not in bucket["source_apps"]:
                    bucket["source_apps"].append(str(r["source_app"]))

    rituals = sorted(
        (b for b in first_turn_counts.values() if int(b["count"]) >= 2),
        key=lambda b: (-int(b["count"]), str(b["prompt"])),
    )[:limit]
    return {
        "explicit_prompts": explicit,
        "repeated_rituals": rituals,
    }
