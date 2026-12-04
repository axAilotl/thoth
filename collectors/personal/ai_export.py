"""AI Export Parser — wired to the unified ConversationStore & WebChatExportImporter."""

from __future__ import annotations

from pathlib import Path
from typing import Optional

from core.conversations import (
    ConversationStore,
    LocalAgentHarnessScanner,
    WebChatExportImporter,
)
from core.metadata_db import MetadataDB, get_metadata_db


class AIExportParser:
    """Parser for Claude, ChatGPT, and local AI editor/agent sessions."""

    def __init__(
        self,
        db: Optional[MetadataDB] = None,
        *,
        store: Optional[ConversationStore] = None,
    ) -> None:
        self.db = db or get_metadata_db()
        self.store = store or ConversationStore(db_path=self.db.db_path)
        self.importer = WebChatExportImporter(self.store)

    def parse_claude_export(self, folder_or_archive_path: str | Path) -> int:
        """Import Anthropic Claude export (.zip, CLOD_manifest-*.json, or directory)."""
        report = self.importer.import_paths(
            [folder_or_archive_path], provider="claude_web"
        )
        return report.total_processed

    def parse_chatgpt_export(self, folder_or_archive_path: str | Path) -> int:
        """Import OpenAI ChatGPT export (.zip or conversations.json directory)."""
        report = self.importer.import_paths(
            [folder_or_archive_path], provider="chatgpt"
        )
        return report.total_processed

    def parse_cursor_session(self, db_or_root_path: str | Path) -> int:
        """Scan Cursor state.vscdb or root directory into the conversation store."""
        target = Path(db_or_root_path).expanduser()
        root = target.parent if target.is_file() else target
        scanner = LocalAgentHarnessScanner(
            self.store, harness_roots={"cursor": (root,)}
        )
        report = scanner.scan(harnesses=("cursor",))
        return report.inserted_count + report.updated_count + report.reused_count
