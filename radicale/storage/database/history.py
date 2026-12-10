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

import binascii
import os
import time
from typing import Iterator, Optional

import radicale.item as radicale_item
from radicale.log import logger
from radicale.storage.database.base import CollectionBase


class CollectionPartHistory(CollectionBase):

    def _update_history_etag(self, href: str,
                             item: Optional[radicale_item.Item]) -> str:
        """Update and return the history etag of ``href``.

        The history keeps one row per current or deleted item. It stores
        the item etag (an empty string for deleted items) and a history
        etag which is a hash over the previous history etag and the item
        etag separated by ``/``.
        """
        connection = self._storage._database.connect()
        row = connection.execute(
            "SELECT etag, history_etag FROM history "
            "WHERE collection_path = ? AND href = ?",
            (self._path, href)).fetchone()
        if row is None:
            cache_etag = ""
            # Initialize with random data to prevent collisions with
            # cleaned expired entries.
            history_etag = binascii.hexlify(os.urandom(16)).decode("ascii")
        else:
            cache_etag = row["etag"]
            history_etag = row["history_etag"]
        etag = item.etag if item else ""
        if etag != cache_etag:
            history_etag = radicale_item.get_etag(
                history_etag + "/" + etag).strip("\"")
            connection.execute(
                "INSERT INTO history "
                "(collection_path, href, etag, history_etag, updated_ns) "
                "VALUES (?, ?, ?, ?, ?) "
                "ON CONFLICT(collection_path, href) DO UPDATE SET "
                "etag = excluded.etag, history_etag = excluded.history_etag, "
                "updated_ns = excluded.updated_ns",
                (self._path, href, etag, history_etag,
                 time.time_ns()))
        return history_etag

    def _get_deleted_history_hrefs(self) -> Iterator[str]:
        """Return the hrefs of deleted items still kept in the history."""
        connection = self._storage._database.connect()
        rows = connection.execute(
            "SELECT history.href FROM history LEFT JOIN items "
            "ON history.collection_path = items.collection_path "
            "AND history.href = items.href "
            "WHERE history.collection_path = ? AND items.href IS NULL "
            "ORDER BY history.rowid",
            (self._path,)).fetchall()
        for row in rows:
            yield row["href"]

    def _clean_history(self) -> None:
        # Delete all expired history entries of deleted items.
        # An age of zero expires every retained entry, matching the cache
        # cleanup of the multifilesystem backend.
        connection = self._storage._database.connect()
        if self._max_sync_token_age > 0:
            age_limit_ns = (
                (time.time() - self._max_sync_token_age) * 1e9)
            cursor = connection.execute(
                "DELETE FROM history "
                "WHERE collection_path = ? AND updated_ns < ? AND href "
                "NOT IN (SELECT href FROM items WHERE collection_path = ?)",
                (self._path, age_limit_ns, self._path))
        else:
            cursor = connection.execute(
                "DELETE FROM history "
                "WHERE collection_path = ? AND href NOT IN "
                "(SELECT href FROM items WHERE collection_path = ?)",
                (self._path, self._path))
        if cursor.rowcount:
            logger.debug("Cleaned %d expired history entries in %r",
                         cursor.rowcount, self.path)
