"""CLI subcommand implementation for `python thoth.py chat ...`."""

from __future__ import annotations

import argparse
import json
import sys
from typing import Any

from core.config import config as default_config
from core.metadata_db import get_metadata_db
from core.path_layout import build_path_layout

from .harnesses import SUPPORTED_HARNESSES, LocalAgentHarnessScanner, build_resume_command
from .importers import WebChatExportImporter
from .models import (
    CURATION_STATUS_ACTIVE,
    CURATION_STATUS_IGNORED,
    CURATION_STATUS_STARRED,
)
from .promotion import mine_conversation_prompts, promote_conversation_to_vault
from .store import ConversationStore


def register_chat_subparser(subparsers: Any) -> argparse.ArgumentParser:
    """Register `chat` subcommand and its actions on the main CLI parser."""
    chat_parser = subparsers.add_parser(
        "chat",
        help="Search, import, scan, curate, and promote web chat exports and local agent sessions",
    )
    chat_parser.add_argument(
        "--json",
        action="store_true",
        dest="chat_json",
        help="Emit machine-readable JSON output",
    )
    chat_sub = chat_parser.add_subparsers(dest="chat_action")

    # search
    p_search = chat_sub.add_parser("search", help="Search conversations and agent sessions")
    p_search.add_argument("query", nargs="?", default="*", help="Search query (default '*')")
    p_search.add_argument("--source", default="", help="Comma-separated source apps (e.g. chatgpt,claude_web,claude_code,omp)")
    p_search.add_argument("--category", choices=["web_export", "local_harness"], help="Filter by source category")
    p_search.add_argument("--workspace", help="Filter by workspace path prefix")
    p_search.add_argument("--role", choices=["user", "assistant", "any"], default="any", help="Restrict match to user prompts or assistant turns")
    p_search.add_argument("--status", default="", help="Comma-separated curation statuses (active,starred,ignored,promoted)")
    p_search.add_argument("--include-ignored", action="store_true", help="Include ignored conversations")
    p_search.add_argument("--include-low-signal", action="store_true", help="Include 1-turn aborted/low-signal sessions")
    p_search.add_argument("--model", help="Filter by model substring")
    p_search.add_argument("--file", dest="file_touched", help="Filter by touched file path substring")
    p_search.add_argument("--limit", type=int, default=20, help="Maximum hits (default 20)")
    p_search.add_argument("--fields", choices=["minimal", "summary", "full"], default="summary", help="Output detail level")
    p_search.add_argument("--json", action="store_true", help="Emit JSON output")

    # view / expand
    for cmd_name, help_text in (
        ("view", "View a conversation or turn window"),
        ("expand", "Expand turns around a target turn index"),
    ):
        p_exp = chat_sub.add_parser(cmd_name, help=help_text)
        p_exp.add_argument("conversation_id", help="Conversation ID (e.g. claude_web:<uuid>) or native ID")
        p_exp.add_argument("-n", "--line", "--turn", dest="turn_index", type=int, default=0, help="Target turn index (0-based)")
        p_exp.add_argument("-C", "--context", dest="context_turns", type=int, default=5, help="Number of surrounding turns")
        p_exp.add_argument("--json", action="store_true", help="Emit JSON output")

    # context
    p_ctx = chat_sub.add_parser("context", help="Find parent/subagent lineage and workspace session cluster")
    p_ctx.add_argument("conversation_id", help="Conversation ID")
    p_ctx.add_argument("--limit", type=int, default=10, help="Max related sessions")
    p_ctx.add_argument("--json", action="store_true", help="Emit JSON output")

    # resume
    p_res = chat_sub.add_parser("resume", help="Print native CLI command to resume a local harness session")
    p_res.add_argument("conversation_id", help="Conversation ID")
    p_res.add_argument("--shell", action="store_true", help="Print bare shell command")
    p_res.add_argument("--json", action="store_true", help="Emit JSON output")

    # import
    p_imp = chat_sub.add_parser("import", help="Import ChatGPT or Anthropic Claude web export (.zip, CLOD_manifest-*.json, or directory)")
    p_imp.add_argument("paths", nargs="+", help="Export archive(s), manifest JSON, or directory")
    p_imp.add_argument("--provider", choices=["auto", "chatgpt", "claude_web"], default="auto", help="Provider override")
    p_imp.add_argument("--json", action="store_true", help="Emit JSON output")

    # scan
    p_scan = chat_sub.add_parser("scan", help="Incrementally scan on-device coding agent session directories")
    p_scan.add_argument("--harnesses", default="", help=f"Comma-separated harnesses ({','.join(SUPPORTED_HARNESSES)})")
    p_scan.add_argument("--limit", type=int, help="Max files per harness")
    p_scan.add_argument("--force", action="store_true", help="Ignore watermarks and re-parse all session files")
    p_scan.add_argument("--json", action="store_true", help="Emit JSON output")

    # promote
    p_prom = chat_sub.add_parser("promote", help="Promote/distill a conversation into knowledge_vault/ with CCF 0.3.0 derived_from link")
    p_prom.add_argument("conversation_id", help="Conversation ID")
    p_prom.add_argument("--mode", choices=["note", "process", "raw-thread"], default="note", help="Promotion mode")
    p_prom.add_argument("--title", help="Custom note title override")
    p_prom.add_argument("--json", action="store_true", help="Emit JSON output")

    # curation: star, ignore, activate
    for action_name, desc in (
        ("star", "Mark a conversation as starred"),
        ("ignore", "Mark a conversation as ignored (hide rage/garbage sessions)"),
        ("activate", "Restore a conversation to active status"),
    ):
        p_cur = chat_sub.add_parser(action_name, help=desc)
        p_cur.add_argument("conversation_id", help="Conversation ID")
        p_cur.add_argument("--json", action="store_true", help="Emit JSON output")

    # prompts
    p_prm = chat_sub.add_parser("prompts", help="Mine repeated user rituals and explicit prompts from conversations")
    p_prm.add_argument("--limit", type=int, default=25, help="Max items per category")
    p_prm.add_argument("--json", action="store_true", help="Emit JSON output")

    # stats
    p_stats = chat_sub.add_parser("stats", help="Show conversation repository counts and compression stats")
    p_stats.add_argument("--json", action="store_true", help="Emit JSON output")

    return chat_parser


def run_chat_cli(args: argparse.Namespace, *, runtime_config: Any = None) -> int:
    cfg = runtime_config or default_config
    layout = build_path_layout(cfg)
    db = get_metadata_db()
    action = getattr(args, "chat_action", None) or "stats"
    as_json = bool(getattr(args, "json", False) or getattr(args, "chat_json", False))

    read_only_actions = {"search", "view", "expand", "context", "resume", "stats", "prompts"}
    store = ConversationStore(
        cfg,
        db_path=db.db_path,
        layout=layout,
        read_only=(action in read_only_actions and db.db_path.exists()),
    )

    if action == "stats":
        payload = store.stats()
        payload["harnesses"] = LocalAgentHarnessScanner(store).discover_status()
        if as_json:
            print(json.dumps(payload, indent=2, ensure_ascii=False))
            return 0
        print(
            f"Conversations: {payload['total_conversations']} | "
            f"Turns: {payload['total_turns']} | "
            f"Compressed archive: {payload['compressed_bytes']:,} B "
            f"(from {payload['uncompressed_bytes']:,} B stripped / {payload['raw_source_bytes']:,} B raw, "
            f"ratio {payload['compression_ratio']}x) | "
            f"CCF linked: {payload.get('ccf_linked_count', 0)}"
        )
        for row in payload.get("by_source_app", ()):
            print(
                f"  - {row['source_app']} ({row['source_category']}): "
                f"{row['conversations']} convs, {row['turns']} turns, "
                f"{row['compressed_bytes']:,} B compressed"
            )
        return 0

    if action == "import":
        importer = WebChatExportImporter(store)
        report = importer.import_paths(args.paths, provider=args.provider)
        payload = report.to_dict()
        if as_json:
            print(json.dumps(payload, indent=2, ensure_ascii=False))
            return 0 if not report.errors else 1
        print(
            f"Imported ({report.provider}): inserted={report.inserted_count}, "
            f"updated={report.updated_count}, reused={report.reused_count}, "
            f"skipped={report.skipped_count}, starter_projects_skipped={report.starter_projects_skipped}"
        )
        if report.missing_manifest_files:
            print("Missing batch files referenced in manifest:")
            for mf in report.missing_manifest_files:
                print(f"  - {mf['filename']} ({mf['category']}): {mf['export_url']}")
        for err in report.errors:
            print(f"  ! {err['path']}: {err['error']}", file=sys.stderr)
        return 0 if not report.errors else 1

    if action == "scan":
        harnesses = [h.strip() for h in (args.harnesses or "").split(",") if h.strip()] or None
        scanner = LocalAgentHarnessScanner(store)
        report = scanner.scan(
            harnesses=harnesses,
            limit_per_harness=args.limit,
            force=bool(args.force),
        )
        payload = report.to_dict()
        if as_json:
            print(json.dumps(payload, indent=2, ensure_ascii=False))
            return 0
        print(
            f"Scanned {', '.join(report.harnesses_scanned)}: "
            f"files={report.files_discovered} (watermarked={report.files_reused_via_watermark}), "
            f"inserted={report.inserted_count}, updated={report.updated_count}, "
            f"reused={report.reused_count}, empty={report.skipped_empty_count}"
        )
        return 0

    if action == "search":
        apps = [a.strip() for a in (args.source or "").split(",") if a.strip()]
        statuses = [s.strip() for s in (args.status or "").split(",") if s.strip()]
        role = None if args.role == "any" else args.role
        payload = store.search(
            args.query,
            source_apps=apps,
            source_category=args.category,
            workspace=args.workspace,
            role=role,
            curation_statuses=statuses,
            include_ignored=bool(args.include_ignored),
            include_low_signal=bool(args.include_low_signal),
            model=args.model,
            file_touched=args.file_touched,
            limit=args.limit,
            fields_mode=args.fields,
        )
        if as_json:
            print(json.dumps(payload, indent=2, ensure_ascii=False))
            return 0
        print(f"Matches: {payload['total_matches']} (showing {len(payload['hits'])})")
        for hit in payload["hits"]:
            print(
                f"- [{hit['conversation_id']}] ({hit['curation_status']}) {hit['title']} "
                f"[turn {hit['turn_index']} {hit['matched_role']}]"
            )
            if hit.get("snippet"):
                print(f"    {hit['snippet'][:200]}")
        return 0

    if action in {"view", "expand"}:
        payload = store.expand_conversation(
            args.conversation_id,
            turn_index=args.turn_index,
            context_turns=args.context_turns,
        )
        if as_json:
            print(json.dumps(payload, indent=2, ensure_ascii=False))
            return 0
        conv = payload["conversation"]
        print(f"# {conv['title']} ({conv['conversation_id']}) [{conv['curation_status']}]")
        for turn in payload["turns"]:
            print(f"\n--- Turn {turn['turn_index']} ({turn['role']}) {turn.get('timestamp', '')} ---")
            if turn.get("thinking_summary"):
                print(f"[Thinking]: {turn['thinking_summary']}")
            print(turn.get("text") or "")
        return 0

    if action == "context":
        payload = store.find_related_context(args.conversation_id, limit=args.limit)
        if as_json:
            print(json.dumps(payload, indent=2, ensure_ascii=False))
            return 0
        print(f"Context for {payload['conversation']['conversation_id']}:")
        print(f"  Lineage: {len(payload['lineage'])} sessions")
        print(f"  Workspace cluster: {len(payload['workspace_cluster'])} sessions")
        return 0

    if action == "resume":
        session = store.get_conversation(args.conversation_id, include_turns=False)
        if session is None:
            raise KeyError(f"Conversation not found: {args.conversation_id}")
        cmd = build_resume_command(session)
        payload = {
            "conversation_id": session["conversation_id"],
            "source_app": session["source_app"],
            "resumable": bool(cmd),
            "command": cmd,
        }
        if as_json:
            print(json.dumps(payload, indent=2, ensure_ascii=False))
            return 0 if cmd else 1
        if not cmd:
            print(f"Session {session['conversation_id']} is not directly resumable via CLI", file=sys.stderr)
            return 1
        print(cmd)
        return 0

    if action == "promote":
        res = promote_conversation_to_vault(
            args.conversation_id,
            mode=args.mode,
            custom_title=args.title,
            store=store,
            runtime_config=cfg,
            layout=layout,
        )
        payload = res.to_dict()
        if as_json:
            print(json.dumps(payload, indent=2, ensure_ascii=False))
            return 0
        print(
            f"Promoted {res.conversation_id} -> {res.relative_vault_path} "
            f"(note_ccf_id={res.note_ccf_id}, link_ccf_id={res.link_ccf_id})"
        )
        return 0

    if action in {"star", "ignore", "activate"}:
        status_map = {
            "star": CURATION_STATUS_STARRED,
            "ignore": CURATION_STATUS_IGNORED,
            "activate": CURATION_STATUS_ACTIVE,
        }
        updated = store.set_curation_status(args.conversation_id, status_map[action])
        if as_json:
            print(json.dumps(updated, indent=2, ensure_ascii=False))
            return 0
        print(f"Updated {updated['conversation_id']} -> curation_status={updated['curation_status']}")
        return 0

    if action == "prompts":
        payload = mine_conversation_prompts(store, limit=args.limit)
        if as_json:
            print(json.dumps(payload, indent=2, ensure_ascii=False))
            return 0
        print(
            f"Explicit prompts: {len(payload['explicit_prompts'])} | "
            f"Repeated rituals: {len(payload['repeated_rituals'])}"
        )
        return 0

    return 0
