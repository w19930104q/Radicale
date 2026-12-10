# This file is part of Radicale - CalDAV and CardDAV server
# Copyright © 2026 Peter Bieringer <pb@bieringer.de>
#
# This library is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This library is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with Radicale.  If not, see <http://www.gnu.org/licenses/>.

"""
SQLite connection used by the database storage backend.

"""

import sqlite3
import threading
from typing import Iterator, Optional

from radicale import types


class RwLock:
    """A process-local readers-writer lock.

    Concurrent readers are allowed while a writer excludes every other
    access. SQLite's own locking serializes access between processes.
    """

    _cond: threading.Condition
    _readers: int
    _writer: bool

    def __init__(self) -> None:
        self._cond = threading.Condition(threading.RLock())
        self._readers = 0
        self._writer = False

    @property
    def locked(self) -> str:
        with self._cond:
            if self._readers > 0:
                return "r"
            if self._writer:
                return "w"
            return ""

    @types.contextmanager
    def acquire(self, mode: str, user: str = "") -> Iterator[None]:
        if mode not in "rw":
            raise ValueError("Invalid mode: %r" % mode)
        with self._cond:
            self._cond.wait_for(lambda: not self._writer and (
                                    mode == "r" or self._readers == 0))
            if mode == "r":
                self._readers += 1
            else:
                self._writer = True
        try:
            yield
        finally:
            with self._cond:
                if mode == "r":
                    self._readers -= 1
                self._writer = False
                if self._readers == 0:
                    self._cond.notify_all()


class Database:
    """Owns the SQLite database and one connection per thread."""

    _path: str
    _busy_timeout: int
    _local: threading.local
    _schema_lock: threading.Lock
    _initialized: bool

    def __init__(self, path: str, busy_timeout: int = 30000) -> None:
        self._path = path
        self._busy_timeout = busy_timeout
        self._local = threading.local()
        self._schema_lock = threading.Lock()
        self._initialized = False
        self._all_connections: list[sqlite3.Connection] = []
        self._connections_lock = threading.Lock()

    @property
    def path(self) -> str:
        return self._path

    def connect(self) -> sqlite3.Connection:
        connection: Optional[sqlite3.Connection] = getattr(
            self._local, "connection", None)
        if connection is not None:
            return connection
        # check_same_thread=False is safe because one connection is only
        # ever handed out to the thread that created it.
        connection = sqlite3.connect(
            self._path, timeout=self._busy_timeout / 1000.0,
            isolation_level=None, check_same_thread=False)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA journal_mode=WAL")
        connection.execute("PRAGMA synchronous=NORMAL")
        connection.execute("PRAGMA foreign_keys=ON")
        connection.execute("PRAGMA busy_timeout=%d" % self._busy_timeout)
        self._local.connection = connection
        with self._connections_lock:
            self._all_connections.append(connection)
        return connection

    @types.contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        """Run a block in one transaction and roll back on any failure.

        The connections run in autocommit mode, so writes have to open an
        explicit transaction explicitly to get all-or-nothing semantics.
        """
        connection = self.connect()
        connection.execute("BEGIN IMMEDIATE")
        try:
            yield connection
        except Exception:
            connection.execute("ROLLBACK")
            raise
        else:
            connection.execute("COMMIT")

    def init_schema(self) -> None:
        with self._schema_lock:
            if self._initialized:
                return
            connection = self.connect()
            connection.executescript("""
CREATE TABLE IF NOT EXISTS collections (
    path TEXT PRIMARY KEY,
    props TEXT NOT NULL DEFAULT '{}',
    modified_ns INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS items (
    collection_path TEXT NOT NULL,
    href TEXT NOT NULL,
    text BLOB NOT NULL,
    updated_ns INTEGER NOT NULL,
    rowid_seq INTEGER PRIMARY KEY AUTOINCREMENT,
    UNIQUE (collection_path, href),
    FOREIGN KEY (collection_path) REFERENCES collections(path) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS history (
    collection_path TEXT NOT NULL,
    href TEXT NOT NULL,
    etag TEXT NOT NULL,
    history_etag TEXT NOT NULL,
    updated_ns INTEGER NOT NULL,
    PRIMARY KEY (collection_path, href),
    FOREIGN KEY (collection_path) REFERENCES collections(path) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS sync_tokens (
    collection_path TEXT NOT NULL,
    token_name TEXT NOT NULL,
    state BLOB NOT NULL,
    updated_ns INTEGER NOT NULL,
    PRIMARY KEY (collection_path, token_name),
    FOREIGN KEY (collection_path) REFERENCES collections(path) ON DELETE CASCADE
);
""")
            self._initialized = True

    def close(self) -> None:
        with self._connections_lock:
            connections = self._all_connections
            self._all_connections = []
        for connection in connections:
            connection.close()
        self._local.connection = None
