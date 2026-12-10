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

from radicale import item as radicale_item
from radicale import pathutils, storage
from radicale.storage import database
from radicale.storage.database.base import StorageBase


class StoragePartMove(StorageBase):

    def move(self, item: radicale_item.Item,
             to_collection: storage.BaseCollection, to_href: str) -> None:
        if not pathutils.is_safe_filesystem_path_component(to_href):
            raise pathutils.UnsafePathError(to_href)
        assert isinstance(to_collection, database.Collection)
        assert isinstance(item.collection, database.Collection)
        assert item.href
        same_collection = item.collection._path == to_collection._path
        # Moving a member onto itself keeps the row unchanged, matching
        # os.replace(src, src) on the filesystem.
        if same_collection and item.href == to_href:
            return
        with self._database.transaction() as connection:
            row = connection.execute(
                "SELECT text, updated_ns FROM items "
                "WHERE collection_path = ? AND href = ?",
                (item.collection._path, item.href)).fetchone()
            if row is None:
                raise storage.ComponentNotFoundError(item.href)
            if same_collection:
                # A rename onto an existing href overwrites it, like
                # os.replace inside one directory. Remove the destination
                # first to avoid the unique constraint on (path, href).
                connection.execute(
                    "DELETE FROM items WHERE collection_path = ? "
                    "AND href = ?",
                    (item.collection._path, to_href))
                # The rename keeps the source member's position.
                connection.execute(
                    "UPDATE items SET href = ? "
                    "WHERE collection_path = ? AND href = ?",
                    (to_href, item.collection._path, item.href))
            else:
                # Move to another collection. An existing destination href
                # is overwritten in place; otherwise a new member is added.
                updated = connection.execute(
                    "UPDATE items SET text = ?, updated_ns = ? "
                    "WHERE collection_path = ? AND href = ?",
                    (row["text"], row["updated_ns"],
                     to_collection._path, to_href)).rowcount
                if not updated:
                    connection.execute(
                        "INSERT INTO items "
                        "(collection_path, href, text, updated_ns) "
                        "VALUES (?, ?, ?, ?)",
                        (to_collection._path, to_href,
                         row["text"], row["updated_ns"]))
                connection.execute(
                    "DELETE FROM items WHERE collection_path = ? AND href = ?",
                    (item.collection._path, item.href))
        # Track the change
        to_collection._update_history_etag(to_href, item)
        item.collection._update_history_etag(item.href, None)
        to_collection._clean_history()
        if not same_collection:
            item.collection._clean_history()

    def move_collection(self, collection: storage.BaseCollection,
                        to_path: str) -> None:
        assert isinstance(collection, database.Collection)
        old_prefix = collection._path
        new_prefix = pathutils.strip_path(to_path)
        with self._database.transaction() as connection:
            if self._collection_exists(connection, new_prefix):
                raise ValueError("Failed to move collection %r => %r: "
                                 "destination exists" %
                                 (old_prefix, new_prefix))
            rows = self._subtree_paths(connection, old_prefix)
            if not rows:
                raise storage.ComponentNotFoundError(old_prefix)
            # Materialize the intermediate collections of the destination.
            self._ensure_ancestors(connection, new_prefix)
            for row in rows:
                new_path = new_prefix + row["path"][len(old_prefix):]
                connection.execute(
                    "INSERT INTO collections (path, props, modified_ns) "
                    "VALUES (?, ?, ?)",
                    (new_path, row["props"], row["modified_ns"]))
            for row in rows:
                old_path = row["path"]
                new_path = new_prefix + old_path[len(old_prefix):]
                connection.execute(
                    "UPDATE items SET collection_path = ? "
                    "WHERE collection_path = ?", (new_path, old_path))
                connection.execute(
                    "UPDATE history SET collection_path = ? "
                    "WHERE collection_path = ?", (new_path, old_path))
                connection.execute(
                    "UPDATE sync_tokens SET collection_path = ? "
                    "WHERE collection_path = ?", (new_path, old_path))
                connection.execute(
                    "DELETE FROM collections WHERE path = ?", (old_path,))
