"""Which requests were already started, and replies not delivered yet. SQLite, so it survives a restart.

A row is written right before the first model call of a turn and is never started again. Request text is not stored; a
reply is stored only until it has been delivered.
"""

import json
import os
import sqlite3
import time
from contextlib import closing
from pathlib import Path
from typing import Any, Optional

# SQS keeps a message for at most 14 days, so an older id cannot be redelivered.
KEEP_SECONDS = 15 * 86400


class RequestStore:
    """Every call opens its own connection: calls come from worker threads."""

    def __init__(self, directory: Path):
        self._path = Path(directory) / "requests.db"

    def _connect(self) -> closing:
        conn = sqlite3.connect(self._path, timeout=5, isolation_level=None)
        conn.execute("PRAGMA synchronous=FULL")
        conn.execute("PRAGMA secure_delete=ON")  # overwrite a delivered reply, not only unlink it
        return closing(conn)

    def open(self, legacy_directory: Optional[Path] = None) -> None:
        self._path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        if legacy_directory is not None and not self._path.exists():
            self._adopt(Path(legacy_directory) / self._path.name)
        os.close(os.open(self._path, os.O_CREAT | os.O_RDWR, 0o600))
        with self._connect() as conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS requests (request_id TEXT PRIMARY KEY, conversation_id TEXT NOT NULL,"
                " state TEXT NOT NULL CHECK (state IN ('running', 'unsent', 'done')), reply TEXT,"
                " updated_at INTEGER NOT NULL)")

    def _adopt(self, legacy: Path) -> None:
        """Take over the file that version 0.1 kept elsewhere, so its requests stay known."""
        if not legacy.is_file():
            return
        copy = self._path.with_suffix(".new")
        copy.unlink(missing_ok=True)
        os.close(os.open(copy, os.O_CREAT | os.O_RDWR, 0o600))
        # Through SQLite: after a crash part of the old file can still be in its journal.
        with closing(sqlite3.connect(legacy, timeout=5)) as old, closing(sqlite3.connect(copy)) as new:
            old.backup(new)
        os.replace(copy, self._path)
        legacy.unlink()

    def known(self, request_id: str) -> bool:
        """Whether the request was claimed before."""
        with self._connect() as conn:
            return conn.execute("SELECT 1 FROM requests WHERE request_id = ?", (request_id,)).fetchone() is not None

    def claim(self, request_id: str, conversation_id: str) -> bool:
        """Durably take a request. False when it was taken before, by this process or an earlier one."""
        now = int(time.time())
        with self._connect() as conn:
            conn.execute("DELETE FROM requests WHERE state = 'done' AND updated_at < ?", (now - KEEP_SECONDS,))
            return conn.execute("INSERT OR IGNORE INTO requests VALUES (?, ?, 'running', NULL, ?)",
                                (request_id, conversation_id, now)).rowcount == 1

    def finish(self, request_id: str, reply: Optional[dict[str, Any]]) -> None:
        """Record the outcome of a running request; the first one stands. ``reply`` waits here until
        :meth:`sent`. None: there is nothing to send."""
        with self._connect() as conn:
            conn.execute("UPDATE requests SET state = ?, reply = ?, updated_at = ?"
                         " WHERE request_id = ? AND state = 'running'",
                         ("unsent" if reply else "done", json.dumps(reply) if reply else None,
                          int(time.time()), request_id))

    def sent(self, request_id: str) -> None:
        with self._connect() as conn:
            conn.execute("UPDATE requests SET state = 'done', reply = NULL, updated_at = ? WHERE request_id = ?",
                         (int(time.time()), request_id))

    def unsent(self) -> list[str]:
        """Ids of finished requests whose reply was not delivered, oldest first."""
        with self._connect() as conn:
            return [row[0] for row in conn.execute(
                "SELECT request_id FROM requests WHERE state = 'unsent' ORDER BY updated_at, rowid")]

    def reply(self, request_id: str) -> Optional[dict[str, Any]]:
        """The reply that still waits for delivery, if any."""
        with self._connect() as conn:
            row = conn.execute("SELECT reply FROM requests WHERE request_id = ? AND state = 'unsent'",
                               (request_id,)).fetchone()
        return json.loads(row[0]) if row else None

    def running(self) -> list[tuple[str, str]]:
        """``(request_id, conversation_id)`` of started requests without an outcome."""
        with self._connect() as conn:
            return conn.execute("SELECT request_id, conversation_id FROM requests WHERE state = 'running'").fetchall()
