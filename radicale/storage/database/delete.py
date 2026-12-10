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

from typing import Optional

from radicale import pathutils, storage
from radicale.storage.database.base import CollectionBase
from radicale.storage.database.history import CollectionPartHistory


class CollectionPartDelete(CollectionPartHistory, CollectionBase):

    def delete(self, href: Optional[str] = None) -> None:
        if href is None:
            with self._storage._database.transaction() as connection:
                # Delete the collection and everything below it. The root
                # collection always exists, so deleting it must not fail
                # even though it has no row of its own.
                if not self._path:
                    connection.execute("DELETE FROM collections")
                    return
                if not self._storage._collection_exists(
                        connection, self._path):
                    raise storage.ComponentNotFoundError(self._path)
                rows = self._storage._subtree_paths(connection, self._path)
                for row in rows:
                    connection.execute(
                        "DELETE FROM collections WHERE path = ?",
                        (row["path"],))
            return
        # Delete an item.
        if not pathutils.is_safe_filesystem_path_component(href):
            raise pathutils.UnsafePathError(href)
        with self._storage._database.transaction() as connection:
            cursor = connection.execute(
                "DELETE FROM items WHERE collection_path = ? AND href = ?",
                (self._path, href))
            if cursor.rowcount == 0:
                raise storage.ComponentNotFoundError(href)
            # Track the change
            self._update_history_etag(href, None)
            self._clean_history()
