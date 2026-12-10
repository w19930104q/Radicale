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

import time
from typing import Iterable, Iterator, Optional, Tuple

import radicale.item as radicale_item
from radicale import pathutils
from radicale.storage.database.base import CollectionBase
from radicale.storage.database.get import CollectionPartGet
from radicale.storage.database.history import CollectionPartHistory


class CollectionPartUpload(CollectionPartGet, CollectionPartHistory,
                           CollectionBase):

    def _item_exists(self, href: str) -> bool:
        connection = self._storage._database.connect()
        return connection.execute(
            "SELECT 1 FROM items WHERE collection_path = ? AND href = ?",
            (self._path, href)).fetchone() is not None

    def upload(self, href: str, item: radicale_item.Item
               ) -> Tuple[radicale_item.Item, Optional[radicale_item.Item]]:
        if not pathutils.is_safe_filesystem_path_component(href):
            raise pathutils.UnsafePathError(href)
        old_item = self._get(href, verify_href=False)
        try:
            now_ns = time.time_ns()
            with self._storage._database.transaction() as connection:
                connection.execute(
                    "INSERT INTO items "
                    "(collection_path, href, text, updated_ns) "
                    "VALUES (?, ?, ?, ?) "
                    "ON CONFLICT(collection_path, href) DO UPDATE SET "
                    "text = excluded.text, updated_ns = excluded.updated_ns",
                    (self._path, href,
                     item.serialize().encode(self._encoding), now_ns))
                connection.execute(
                    "UPDATE collections SET modified_ns = ? WHERE path = ?",
                    (now_ns, self._path))
        except Exception as e:
            raise ValueError("Failed to store item %r in collection %r: %s" %
                             (href, self.path, e)) from e
        # Track the change
        self._update_history_etag(href, item)
        uploaded_item = self._get(href, verify_href=False)
        if uploaded_item is None:
            raise RuntimeError("Storage modified externally")
        return uploaded_item, old_item

    def _upload_all_nonatomic(self, items: Iterable[radicale_item.Item],
                              suffix: str = "") -> None:
        """Upload a new set of items non-atomically."""
        def get_safe_free_hrefs(uid: str) -> Iterator[str]:
            for href in [uid if uid.lower().endswith(suffix.lower())
                         else uid + suffix,
                         radicale_item.get_etag(uid).strip('"') + suffix]:
                if (pathutils.is_safe_filesystem_path_component(href) and
                        not self._item_exists(href)):
                    yield href
            yield radicale_item.find_available_uid(
                lambda href: not (
                    pathutils.is_safe_filesystem_path_component(href) and
                    not self._item_exists(href)), suffix)

        connection = self._storage._database.connect()
        for item in items:
            uid = item.uid
            for href in get_safe_free_hrefs(uid):
                if not self._item_exists(href):
                    break
            else:
                raise RuntimeError("No href found for item %r in temporary "
                                   "collection %r" % (uid, self.path))
            connection.execute(
                "INSERT INTO items (collection_path, href, text, updated_ns) "
                "VALUES (?, ?, ?, ?)",
                (self._path, href, item.serialize().encode(self._encoding), time.time_ns()))
            # prepare() leaves href empty. Replacements are matched by the
            # href that was actually written, which is not always uid+suffix.
            item.href = href
