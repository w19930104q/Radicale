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
Storage backend that stores calendars and address books in a SQLite database.

The stored data, the change history and the sync-token states are the same
as the ones of the multifilesystem backend. Only the medium changes from
files and folders to database rows, so clients observe the same etags,
sync tokens and concurrent-modification behavior.
"""

import time
from typing import ClassVar, Optional, Type

import radicale.item as radicale_item
from radicale import config
from radicale.storage.database.base import CollectionBase, StorageBase
from radicale.storage.database.create_collection import \
    StoragePartCreateCollection
from radicale.storage.database.delete import CollectionPartDelete
from radicale.storage.database.discover import StoragePartDiscover
from radicale.storage.database.get import CollectionPartGet
from radicale.storage.database.lock import StoragePartLock
from radicale.storage.database.meta import CollectionPartMeta
from radicale.storage.database.migrate import \
    migrate_filesystem_to_database as _migrate_filesystem_to_database
from radicale.storage.database.move import StoragePartMove
from radicale.storage.database.sync import CollectionPartSync
from radicale.storage.database.upload import CollectionPartUpload
from radicale.storage.database.verify import StoragePartVerify


class Collection(
        CollectionPartDelete, CollectionPartMeta, CollectionPartSync,
        CollectionPartUpload, CollectionPartGet, CollectionBase):

    def __init__(self, storage_: "Storage", path: str) -> None:
        super().__init__(storage_, path)

    @property
    def path(self) -> str:
        return self._path

    @property
    def last_modified(self) -> str:
        if not self._path:
            # The root collection has no row; use the storage creation time
            # so the value is stable for the lifetime of the process.
            last_ns = self._storage._created_ns
            return time.strftime("%a, %d %b %Y %H:%M:%S GMT",
                                 time.gmtime(last_ns / 1e9))
        connection = self._storage._database.connect()
        row = connection.execute(
            "SELECT (SELECT modified_ns FROM collections WHERE path = ?) "
            "AS collection_ns, "
            "(SELECT MAX(updated_ns) FROM items WHERE collection_path = ?) "
            "AS item_ns",
            (self._path, self._path)).fetchone()
        last_ns = max(value for value in (row["collection_ns"],
                                          row["item_ns"])
                      if value is not None)
        return time.strftime("%a, %d %b %Y %H:%M:%S GMT",
                             time.gmtime(last_ns / 1e9))

    @property
    def etag(self) -> str:
        # reuse cached value while the storage is read-only
        if self._storage._lock.locked == "w" or self._etag_cache is None:
            self._etag_cache = super().etag
        return self._etag_cache

    def has_uid(self, uid: str) -> bool:
        # Fast path: hrefs derived from the uid are deterministic. Only
        # scan all items if none of these candidates exists, e.g. when an
        # item was uploaded to a custom href.
        suffix = {"VCALENDAR": ".ics", "VADDRESSBOOK": ".vcf"}.get(
            self.tag or "", "")
        candidates = [uid + suffix,
                      radicale_item.get_etag(uid).strip('"') + suffix]
        for href in candidates:
            item = self._get(href, verify_href=False)
            if item is not None and item.uid == uid:
                return True
        return super().has_uid(uid)


class Storage(
        StoragePartCreateCollection, StoragePartLock, StoragePartMove,
        StoragePartVerify, StoragePartDiscover, StorageBase):

    _collection_class: ClassVar[Type[Collection]] = Collection

    def __init__(self, configuration: config.Configuration) -> None:
        super().__init__(configuration)

    def migrate_from_filesystem(self, filesystem_folder: Optional[str] = None
                                ) -> "tuple[int, int]":
        """Import the data of a multifilesystem storage folder."""
        if filesystem_folder is None:
            filesystem_folder = self.configuration.get(
                "storage", "filesystem_folder")
        return _migrate_filesystem_to_database(
            self, filesystem_folder,
            self.configuration.get("storage", "filesystem_cache_folder"))

    def close(self) -> None:
        """Close every SQLite connection opened by this storage."""
        self._database.close()
