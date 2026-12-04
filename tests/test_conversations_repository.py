"""End-to-end tests for the Unified Chat & Agent Session Knowledge Repository (thoth-7pb5)."""

from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys
import zipfile

try:
    import pytest
except ImportError:
    pytest = None  # type: ignore[assignment]

from ccf.backfill import backfill as ccf_backfill
from ccf.metadata import CcfMetadataService
from ccf.objects import validate_object
from ccf.store import ObjectStore
from core.agent_surface import AgentSurfaceService
from core.config import Config
from core.conversations import (
    CURATION_STATUS_ACTIVE,
    CURATION_STATUS_IGNORED,
    CURATION_STATUS_PROMOTED,
    CURATION_STATUS_STARRED,
    QUALITY_TIER_LOW_SIGNAL,
    QUALITY_TIER_NORMAL,
    ConversationStore,
    LocalAgentHarnessScanner,
    WebChatExportImporter,
    build_resume_command,
    mine_conversation_prompts,
    promote_conversation_to_vault,
    read_conversation_bundle,
)
from core.mcp_server import ThothMCPServer
from core.metadata_db import MetadataDB
from core.path_layout import build_path_layout
from keeper_profile import KeeperProfile, KeeperProfileConfig


def _make_isolated_env(tmp_path: Path):
    cfg = Config()
    cfg.data = {}
    cfg.set("paths.vault_dir", str(tmp_path / "vault"))
    cfg.set("paths.wiki_dir", "wiki")
    cfg.set("paths.system_dir", ".thoth_system")
    cfg.set("paths.cache_dir", "graphql_cache")
    cfg.set("paths.raw_dir", "raw")
    cfg.set("paths.library_dir", "library")
    cfg.set("paths.digests_dir", "_digests")
    cfg.set("database.path", "meta.db")
    cfg.set(
        "database.ccf",
        {
            "enabled": True,
            "path": "ccf/metadata.sqlite3",
            "device": "test-device",
        },
    )
    layout = build_path_layout(cfg, project_root=tmp_path)
    layout.ensure_directories()
    db = MetadataDB(str(layout.database_path))
    ccf_store = ObjectStore(
        layout.system_root / "ccf" / "metadata.sqlite3",
        device="test-device",
    )
    ccf_service = CcfMetadataService(ccf_store, vault_root=layout.vault_root)
    store = ConversationStore(
        cfg,
        db_path=layout.database_path,
        layout=layout,
        ccf_service=ccf_service,
    )
    return cfg, layout, db, ccf_store, ccf_service, store


def test_claude_v1_manifest_and_split_zip_import_strips_system_bloat(tmp_path: Path):
    cfg, layout, db, ccf_store, ccf_service, store = _make_isolated_env(tmp_path)
    export_dir = tmp_path / "claude_export"
    export_dir.mkdir()

    # 1. Write manifest referencing 3 batch zips + 1 missing batch zip
    manifest = {
        "instructions": "Download each file using the export_url.",
        "created_at": "2026-10-25T20:53:08.523377+00:00",
        "total_files": 3,
        "version": "1.0",
        "data_files": [
            {
                "batch_index": 0,
                "export_url": "https://claude.ai/export/test/download/000",
                "category": "light_metadata",
                "part": 0,
                "filename": "light_metadata-000.zip",
            },
            {
                "batch_index": 1,
                "export_url": "https://claude.ai/export/test/download/111",
                "category": "projects",
                "part": 0,
                "filename": "projects-000.zip",
            },
            {
                "batch_index": 2,
                "export_url": "https://claude.ai/export/test/download/222",
                "category": "conversations",
                "part": 0,
                "filename": "conversations-000.zip",
            },
        ],
    }
    manifest_path = export_dir / "CLOD_manifest-test.json"
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")

    # 2. Write projects-000.zip with 1 starter project (skipped) and 1 custom project (kept)
    with zipfile.ZipFile(export_dir / "projects-000.zip", "w") as zf:
        zf.writestr(
            "projects/starter-uuid.json",
            json.dumps(
                {
                    "uuid": "starter-uuid",
                    "name": "How to use Claude",
                    "description": "Starter guide",
                    "is_starter_project": True,
                    "docs": [{"uuid": "d1", "filename": "guide.md", "content": "Starter"}],
                }
            ),
        )
        zf.writestr(
            "projects/custom-proj-uuid.json",
            json.dumps(
                {
                    "uuid": "custom-proj-uuid",
                    "name": "Cissa Hardware Architecture",
                    "description": "BLE and audio DSP notes",
                    "is_starter_project": False,
                    "prompt_template": "Always verify end-to-end contracts.",
                    "created_at": "2026-10-10T12:00:00Z",
                    "updated_at": "2026-10-12T12:00:00Z",
                    "docs": [
                        {
                            "uuid": "doc-1",
                            "filename": "dsp_spec.md",
                            "content": "Opus 16kHz framing specification.",
                            "created_at": "2026-10-10T12:05:00Z",
                        }
                    ],
                }
            ),
        )

    # 3. Write conversations-000.zip with injected_prompt_block, tool_result, and unsupported block stub
    conversations_payload = [
        {
            "uuid": "conv-bcorp-1",
            "name": "B Corp mission statement",
            "summary": "",
            "project_uuid": "custom-proj-uuid",
            "created_at": "2026-10-15T23:25:46.032562Z",
            "updated_at": "2026-10-15T23:26:00.077116Z",
            "chat_messages": [
                {
                    "uuid": "msg-1",
                    "sender": "human",
                    "text": "for b corp mission how this sound? strengthen digital autonomy and repairability",
                    "created_at": "2026-10-15T23:25:46.111480Z",
                    "content": [
                        {
                            "type": "text",
                            "text": "for b corp mission how this sound? strengthen digital autonomy and repairability",
                        },
                        {
                            "type": "injected_prompt_block",
                            "injection_source": "deferred_tools_delta",
                            "prompt": "<system-reminder>\nmcp__Magic_Patterns__ask_magicos\n</system-reminder>",
                        },
                    ],
                },
                {
                    "uuid": "msg-2",
                    "sender": "assistant",
                    "text": "\n```\nThis block is not supported on your current device yet.\n```\n\nIt is strong on digital autonomy and repairability.",
                    "created_at": "2026-10-15T23:26:00.077116Z",
                    "content": [
                        {
                            "type": "thinking",
                            "thinking": "",
                            "summaries": [
                                {"summary": "Reviewing benefit corporation mission statement."}
                            ],
                        },
                        {
                            "type": "tool_use",
                            "name": "WebFetch",
                            "input": {"url": "https://fs.blog/water"},
                        },
                        {
                            "type": "tool_result",
                            "name": "web_fetch",
                            "content": [
                                {
                                    "type": "knowledge",
                                    "title": "Water Speech",
                                    "url": "https://fs.blog/water",
                                    "text": "GIANT_SCRAPED_WEBPAGE_PAYLOAD_SHOULD_NOT_BE_INDEXED_999",
                                }
                            ],
                        },
                        {
                            "type": "text",
                            "text": "It is strong on digital autonomy and repairability.",
                        },
                    ],
                },
            ],
        }
    ]
    with zipfile.ZipFile(export_dir / "conversations-000.zip", "w") as zf:
        zf.writestr("conversations.json", json.dumps(conversations_payload))
    with zipfile.ZipFile(export_dir / "light_metadata-000.zip", "w") as zf:
        zf.writestr("users.json", json.dumps([{"uuid": "u1", "full_name": "Alex"}]))

    importer = WebChatExportImporter(store)
    report = importer.import_paths([manifest_path])

    assert report.provider == "claude_web"
    assert report.inserted_count == 2  # 1 conversation + 1 non-starter project
    assert report.starter_projects_skipped == 1
    assert [p for p in layout.vault_root.rglob("*") if p.is_file()] == []  # Zero raw files in Obsidian vault

    conv = store.get_conversation("claude_web:conv-bcorp-1", include_turns=True)
    assert conv is not None
    assert conv["project_name"] == "Cissa Hardware Architecture"
    assert len(conv["turns"]) == 2
    assert "This block is not supported" not in conv["turns"][1]["text"]
    assert conv["turns"][1]["thinking_summary"] == "Reviewing benefit corporation mission statement."

    # Verify injected_prompt_block and tool_result body were stripped from FTS5
    assert store.search("mcp__Magic_Patterns__ask_magicos")["total_matches"] == 0
    assert store.search("GIANT_SCRAPED_WEBPAGE_PAYLOAD_SHOULD_NOT_BE_INDEXED_999")["total_matches"] == 0
    assert store.search("digital autonomy repairability")["total_matches"] == 1

    # Verify CCF 0.3.0 object validity
    ccf_obj = ccf_store.get(conv["ccf_object_id"])
    assert ccf_obj is not None
    assert ccf_obj["type"] == "conversation"
    assert ccf_obj["source"]["app"] == "claude_web"
    assert validate_object(ccf_obj) == []


def test_chatgpt_dag_import_preserves_starred_and_thoughts_and_idempotency(tmp_path: Path):
    cfg, layout, db, ccf_store, ccf_service, store = _make_isolated_env(tmp_path)
    chatgpt_zip = tmp_path / "chatgpt_export.zip"

    conversations = [
        {
            "id": "gpt-conv-1",
            "conversation_id": "gpt-conv-1",
            "title": "Code Graph Architecture",
            "create_time": 1755000000.0,
            "update_time": 1755000600.0,
            "default_model_slug": "gpt-5-thinking",
            "is_starred": True,
            "current_node": "node-asst-1",
            "mapping": {
                "node-root": {
                    "id": "node-root",
                    "parent": None,
                    "children": ["node-user-edit-1", "node-user-edit-2"],
                    "message": None,
                },
                "node-user-edit-1": {
                    "id": "node-user-edit-1",
                    "parent": "node-root",
                    "children": [],
                    "message": {
                        "id": "node-user-edit-1",
                        "author": {"role": "user"},
                        "create_time": 1755000010.0,
                        "content": {"content_type": "text", "parts": ["Old draft prompt"]},
                    },
                },
                "node-user-edit-2": {
                    "id": "node-user-edit-2",
                    "parent": "node-root",
                    "children": ["node-thoughts", "node-recap"],
                    "message": {
                        "id": "node-user-edit-2",
                        "author": {"role": "user"},
                        "create_time": 1755000020.0,
                        "content": {
                            "content_type": "text",
                            "parts": ["Compare code intelligence graph databases for Thoth"],
                        },
                    },
                },
                "node-thoughts": {
                    "id": "node-thoughts",
                    "parent": "node-user-edit-2",
                    "children": ["node-recap"],
                    "message": {
                        "id": "node-thoughts",
                        "author": {"role": "assistant"},
                        "create_time": 1755000030.0,
                        "content": {
                            "content_type": "thoughts",
                            "thoughts": [
                                {
                                    "summary": "Comparing graph solutions",
                                    "content": "Prioritizing incremental symbol indexing over heavy graph servers.",
                                    "finished": True,
                                }
                            ],
                        },
                    },
                },
                "node-recap": {
                    "id": "node-recap",
                    "parent": "node-thoughts",
                    "children": ["node-asst-1"],
                    "message": {
                        "id": "node-recap",
                        "author": {"role": "assistant"},
                        "create_time": 1755000040.0,
                        "content": {
                            "content_type": "reasoning_recap",
                            "content": "Worked for 1m 12s",
                        },
                    },
                },
                "node-asst-1": {
                    "id": "node-asst-1",
                    "parent": "node-recap",
                    "children": [],
                    "message": {
                        "id": "node-asst-1",
                        "author": {"role": "assistant"},
                        "create_time": 1755000050.0,
                        "metadata": {"model_slug": "gpt-5-thinking"},
                        "content": {
                            "content_type": "text",
                            "parts": ["Use SQLite FTS5 with CCF 0.3.0 links instead of a separate graph server."],
                        },
                    },
                },
            },
        }
    ]
    with zipfile.ZipFile(chatgpt_zip, "w") as zf:
        zf.writestr("conversations.json", json.dumps(conversations))

    importer = WebChatExportImporter(store)
    rep1 = importer.import_paths([chatgpt_zip])
    assert rep1.inserted_count == 1

    conv = store.get_conversation("chatgpt:gpt-conv-1", include_turns=True)
    assert conv is not None
    assert conv["curation_status"] == CURATION_STATUS_STARRED
    assert len(conv["turns"]) == 2
    assert conv["turns"][0]["branch_note"] == "branch 2/2"
    assert "Comparing graph solutions" in (conv["turns"][1]["thinking_summary"] or "")
    assert "Worked for 1m 12s" not in conv["turns"][1]["text"]

    # Re-importing the exact same export reuses without rewriting
    rep2 = importer.import_paths([chatgpt_zip])
    assert rep2.reused_count == 1
    assert rep2.inserted_count == 0


def test_local_harness_scanner_watermarks_survival_and_promotion(tmp_path: Path):
    cfg, layout, db, ccf_store, ccf_service, store = _make_isolated_env(tmp_path)
    claude_dir = tmp_path / "harnesses" / "claude_code" / "proj-a"
    omp_dir = tmp_path / "harnesses" / "omp"
    claude_dir.mkdir(parents=True)
    omp_dir.mkdir(parents=True)

    # 1. Write a Claude Code session with a massive tool_result that must be stripped
    cc_file = claude_dir / "sess-cc-101.jsonl"
    cc_lines = [
        {"type": "ai-title", "aiTitle": "Fix CCF 0.3.0 Merge Conflict", "sessionId": "sess-cc-101"},
        {
            "type": "user",
            "sessionId": "sess-cc-101",
            "cwd": "/home/vega/Projects/cissa/thoth",
            "gitBranch": "integrate/ccf-0.3.0",
            "timestamp": "2026-10-25T10:00:00Z",
            "message": {
                "role": "user",
                "content": "Prompt: Audit the CCF 0.3.0 merge key ordering and fix any timestamp drift.",
            },
        },
        {
            "type": "assistant",
            "sessionId": "sess-cc-101",
            "timestamp": "2026-10-25T10:01:00Z",
            "message": {
                "role": "assistant",
                "model": "claude-opus-4-6",
                "content": [
                    {"type": "thinking", "thinking": "Checking ccf/objects.py merge_key tuple."},
                    {
                        "type": "tool_use",
                        "name": "Read",
                        "input": {"file_path": "/home/vega/Projects/cissa/thoth/ccf/objects.py"},
                    },
                    {
                        "type": "text",
                        "text": "Verified merge_key orders by (rev, updated, device, canonical_bytes).",
                    },
                ],
            },
        },
        {
            "type": "user",
            "sessionId": "sess-cc-101",
            "timestamp": "2026-10-25T10:01:05Z",
            "message": {
                "role": "user",
                "content": [
                    {
                        "type": "tool_result",
                        "content": "RAW_TOOL_STDOUT_NOISE_987654321 " * 200,
                    }
                ],
            },
        },
    ]
    cc_file.write_text("\n".join(json.dumps(x) for x in cc_lines) + "\n", encoding="utf-8")

    # 2. Write a trivial 1-turn aborted OMP session (should be flagged low_signal)
    omp_file = omp_dir / "sess-omp-aborted.jsonl"
    omp_lines = [
        {"type": "session", "id": "sess-omp-aborted", "cwd": "/tmp", "timestamp": "2026-10-25T11:00:00Z"},
        {"type": "message", "timestamp": "2026-10-25T11:00:01Z", "message": {"role": "user", "content": "exit"}},
    ]
    omp_file.write_text("\n".join(json.dumps(x) for x in omp_lines) + "\n", encoding="utf-8")

    scanner = LocalAgentHarnessScanner(
        store,
        harness_roots={
            "claude_code": (claude_dir,),
            "omp": (omp_dir,),
        },
    )
    scan1 = scanner.scan()
    assert scan1.inserted_count == 2
    assert scan1.files_reused_via_watermark == 0

    # Second scan hits stat watermarks immediately
    scan2 = scanner.scan()
    assert scan2.files_reused_via_watermark == 2
    assert scan2.inserted_count == 0

    # Tool stdout noise was stripped, while files_touched and prose were indexed
    assert store.search("RAW_TOOL_STDOUT_NOISE_987654321")["total_matches"] == 0
    hits = store.search("merge_key canonical_bytes", workspace="/home/vega/Projects/cissa/thoth")
    assert hits["total_matches"] == 1
    assert hits["hits"][0]["conversation_id"] == "claude_code:sess-cc-101"
    assert "/home/vega/Projects/cissa/thoth/ccf/objects.py" in hits["hits"][0]["files_touched"]
    # Low-signal aborted session is excluded from default search
    default_all = store.search("*")
    assert [h["conversation_id"] for h in default_all["hits"]] == ["claude_code:sess-cc-101"]
    with_low = store.search("*", include_low_signal=True)
    assert len(with_low["hits"]) == 2

    # Simulate 30-day harness auto-deletion: delete cc_file from disk and verify expansion still works!
    cc_file.unlink()
    expanded = store.expand_conversation("claude_code:sess-cc-101", turn_index=1, context_turns=2)
    assert len(expanded["turns"]) == 2
    assert "merge_key" in expanded["turns"][1]["text"]

    # Verify resume command generation
    resume_cmd = build_resume_command(expanded["conversation"])
    assert resume_cmd is not None
    assert "claude --resume sess-cc-101" in resume_cmd

    # Verify Keeper read-only query works over raw/chat_archive and respects 'ignored' curation
    keeper = KeeperProfile(
        KeeperProfileConfig(db_path=layout.database_path, allowed_roots=["raw/chat_archive"])
    )
    assert keeper.readiness().status == "ready"
    kq = keeper.query("merge_key", limit=5)
    assert kq.total == 1

    store.set_curation_status("claude_code:sess-cc-101", CURATION_STATUS_IGNORED)
    assert keeper.query("merge_key", limit=5).total == 0
    store.set_curation_status("claude_code:sess-cc-101", CURATION_STATUS_ACTIVE)

    # Promote conversation to Obsidian vault and verify CCF 0.3.0 derived_from link
    prom = promote_conversation_to_vault(
        "claude_code:sess-cc-101",
        mode="process",
        store=store,
        runtime_config=cfg,
        layout=layout,
        ccf_service=ccf_service,
    )
    assert Path(prom.vault_path).is_file()
    vault_text = Path(prom.vault_path).read_text(encoding="utf-8")
    assert f"ccf_id: {prom.note_ccf_id}" in vault_text
    assert prom.link_ccf_id is not None
    link_obj = ccf_store.get(prom.link_ccf_id)
    assert link_obj is not None
    assert link_obj["rel"] == "derived_from"
    assert link_obj["from"] == prom.note_ccf_id
    assert link_obj["to"] == prom.conversation_ccf_id

    # Verify prompt mining finds the explicit 'Prompt:' turn
    mined = mine_conversation_prompts(store)
    assert len(mined["explicit_prompts"]) == 1
    assert mined["explicit_prompts"][0]["conversation_id"] == "claude_code:sess-cc-101"

    # Verify CCF backfill also processes conversation_sessions cleanly
    backfill_report = ccf_backfill(ccf_service, layout.database_path)
    assert backfill_report["counts"].get("conversations", 0) >= 2
    assert backfill_report["errors"] == []


def test_mcp_and_api_surfaces_for_conversations(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    from fastapi.testclient import TestClient
    cfg, layout, db, ccf_store, ccf_service, store = _make_isolated_env(tmp_path)
    export_json = tmp_path / "conversations.json"
    export_json.write_text(
        json.dumps(
            [
                {
                    "uuid": "mcp-conv-1",
                    "name": "Thoth MCP Chat Test",
                    "summary": "Testing MCP and FastAPI chat routes",
                    "created_at": "2026-10-25T15:00:00Z",
                    "updated_at": "2026-10-25T15:05:00Z",
                    "chat_messages": [
                        {
                            "uuid": "m1",
                            "sender": "human",
                            "text": "How does Thoth index agent chats without duplicating 14GB?",
                            "created_at": "2026-10-25T15:00:00Z",
                        },
                        {
                            "uuid": "m2",
                            "sender": "assistant",
                            "text": "Thoth strips tool stdout bloat and uses zstd turn archives plus SQLite FTS5.",
                            "created_at": "2026-10-25T15:01:00Z",
                        },
                    ],
                }
            ]
        ),
        encoding="utf-8",
    )

    # Test MCP surface
    service = AgentSurfaceService(cfg, layout=layout, db=db)
    mcp = ThothMCPServer(service)
    tool_names = {t["name"] for t in mcp.list_tools()["tools"]}
    assert {"chat_search", "chat_expand", "chat_context"}.issubset(tool_names)

    # Import via FastAPI endpoint
    import thoth_api

    monkeypatch.setattr(thoth_api, "config", cfg)
    monkeypatch.setattr(thoth_api, "get_metadata_db", lambda: db)
    monkeypatch.setattr(thoth_api, "build_path_layout", lambda _c: layout)
    client = TestClient(thoth_api.app)

    imp_resp = client.post(
        "/api/chats/import",
        json={"paths": [str(export_json)], "provider": "claude_web"},
    )
    assert imp_resp.status_code == 200
    assert imp_resp.json()["inserted_count"] == 1

    # Query via MCP chat_search and chat_expand
    search_res = json.loads(
        mcp.call_tool("chat_search", {"query": "zstd FTS5"})["content"][0]["text"]
    )
    assert search_res["total_matches"] == 1
    assert search_res["hits"][0]["conversation_id"] == "claude_web:mcp-conv-1"

    expand_res = json.loads(
        mcp.call_tool(
            "chat_expand",
            {"conversation_id": "claude_web:mcp-conv-1", "turn_index": 1, "context_turns": 1},
        )["content"][0]["text"]
    )
    assert len(expand_res["turns"]) == 2

    # Query via FastAPI endpoints
    stats_resp = client.get("/api/chats/stats")
    assert stats_resp.status_code == 200
    assert stats_resp.json()["total_conversations"] == 1

    cur_resp = client.post(
        "/api/chats/curation",
        json={"conversation_id": "claude_web:mcp-conv-1", "curation_status": "starred"},
    )
    assert cur_resp.status_code == 200
    assert cur_resp.json()["curation_status"] == "starred"

    prom_resp = client.post(
        "/api/chats/promote",
        json={"conversation_id": "claude_web:mcp-conv-1", "mode": "note"},
    )
    assert prom_resp.status_code == 200
    assert prom_resp.json()["relative_vault_path"].startswith("threads/")


def test_chat_cli_subcommands_end_to_end(tmp_path: Path):
    import argparse
    from core.conversations.cli import register_chat_subparser, run_chat_cli

    cfg, layout, db, ccf_store, ccf_service, store = _make_isolated_env(tmp_path)
    export_json = tmp_path / "conversations.json"
    export_json.write_text(
        json.dumps(
            [
                {
                    "uuid": "cli-conv-1",
                    "name": "CLI Verification Thread",
                    "summary": "",
                    "created_at": "2026-10-25T18:00:00Z",
                    "updated_at": "2026-10-25T18:05:00Z",
                    "chat_messages": [
                        {
                            "uuid": "u1",
                            "sender": "human",
                            "text": "How do we unify Cissa and Thoth over CCF 0.3.0?",
                            "created_at": "2026-10-25T18:00:00Z",
                        },
                        {
                            "uuid": "a1",
                            "sender": "assistant",
                            "text": "Use CCF 0.3.0 records and links with read-only Keeper MCP.",
                            "created_at": "2026-10-25T18:01:00Z",
                        },
                    ],
                }
            ]
        ),
        encoding="utf-8",
    )

    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command")
    register_chat_subparser(sub)

    import core.conversations.cli as cli_mod

    orig_get_db = cli_mod.get_metadata_db
    orig_build_layout = cli_mod.build_path_layout
    cli_mod.get_metadata_db = lambda: db
    cli_mod.build_path_layout = lambda _c: layout
    try:
        for argv in (
            ["chat", "import", str(export_json), "--provider", "claude_web", "--json"],
            ["chat", "search", "unify Cissa Thoth", "--json"],
            ["chat", "expand", "claude_web:cli-conv-1", "--turn", "0", "--context", "2", "--json"],
            ["chat", "star", "claude_web:cli-conv-1", "--json"],
            ["chat", "promote", "claude_web:cli-conv-1", "--mode", "note", "--json"],
            ["chat", "stats", "--json"],
        ):
            parsed = parser.parse_args(argv)
            rc = run_chat_cli(parsed, runtime_config=cfg)
            assert rc == 0
    finally:
        cli_mod.get_metadata_db = orig_get_db
        cli_mod.build_path_layout = orig_build_layout
