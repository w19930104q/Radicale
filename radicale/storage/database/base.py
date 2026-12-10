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
Base classes of the database storage backend.

The data model (collections, items, their history and the sync-token
states) is the same as the one of the multifilesystem backend, only the
medium changes from files to SQLite rows.
"""

import os
import time
from typing import ClassVar, Optional, Type

from radicale import config, pathutils, storage
from radicale.log import logger
from radicale.storage import database  # noqa:F401
from radicale.storage.database.connection import Database, RwLock


class CollectionBase(storage.BaseCollection):

    _storage: "database.Storage"
    _path: str
    _encoding: str
    _skip_broken_item: bool

    def __init__(self, storage_: "database.Storage", path: str) -> None:
        super().__init__()
        self._storage = storage_
        # Path should already be sanitized; collections keep the stripped
        # form like the multifilesystem backend does.
        self._path = pathutils.strip_path(path)
        self._encoding = storage_.configuration.get("encoding", "stock")
        self._skip_broken_item = storage_.configuration.get(
            "storage", "skip_broken_item")
        self._max_sync_token_age = storage_.configuration.get(
            "storage", "max_sync_token_age")
        self._meta_cache: Optional[dict] = None
        self._etag_cache: Optional[str] = None


class StorageBase(storage.BaseStorage):

    _collection_class: ClassVar[Type["database.Collection"]]

    _database_url: str
    _database: Database
    _lock: RwLock
    _max_resource_size: int
    _group_collections_folder: str
    _hook: str

    # SQLite stores arbitrary unicode text, so none of the filesystem
    # limitations of the multifilesystem backend apply.
    _is_collision_free = True
    _supports_unicode = True
    _supports_trailing_whitespace = True
    _supports_problematic_chars = True

    def __init__(self, configuration: config.Configuration) -> None:
        super().__init__(configuration)
        self._filesystem_folder = configuration.get(
            "storage", "filesystem_folder")
        self._database_url = configuration.get("storage", "database_url")
        if not self._database_url:
            self._database_url = os.path.join(
                configuration.get("storage", "filesystem_folder"),
                "collection-db", "radicale.sqlite")
        database_folder = os.path.dirname(self._database_url)
        if database_folder and not os.path.isdir(database_folder):
            os.makedirs(database_folder, exist_ok=True)
        self._database = Database(self._database_url)
        self._database.init_schema()
        self._lock = RwLock()
        self._max_resource_size = configuration.get(
            "server", "max_resource_size")
        self._max_vevent_rrule_occurrence = configuration.get(
            "server", "max_vevent_rrule_occurrence")
        self._group_collections_folder = configuration.get(
            "group", "group_collections_folder")
        self._hook = configuration.get("storage", "hook")
        self._created_ns = time.time_ns()
        logger.info("Storage location: %r", self._database_url)

    def _collection_exists(self, connection, path: str) -> bool:
        # The root collection always exists, even though it has no row.
        if not path:
            return True
        return connection.execute(
            "SELECT 1 FROM collections WHERE path = ?",
            (path,)).fetchone() is not None

    @staticmethod
    def _subtree_paths(connection, path: str):
        """Return the collection rows of ``path`` and every descendant.

        A literal prefix comparison is used instead of ``LIKE``, so path
        components containing ``_`` or ``%`` are not treated as wildcards.
        """
        prefix = path + "/"
        return connection.execute(
            "SELECT path, props, modified_ns FROM collections "
            "WHERE path = ? OR substr(path, 1, ?) = ? ORDER BY path",
            (path, len(prefix), prefix)).fetchall()

    @staticmethod
    def _ensure_ancestors(connection, sane_path: str) -> None:
        """Materialize every intermediate collection of ``sane_path``.

        This mirrors the directories a filesystem backend creates on the
        way to a nested collection.
        """
        parts = sane_path.split("/")
        for index in range(1, len(parts)):
            ancestor = "/".join(parts[:index])
            connection.execute(
                "INSERT OR IGNORE INTO collections "
                "(path, props, modified_ns) VALUES (?, '{}', ?)",
                (ancestor, time.time_ns()))
