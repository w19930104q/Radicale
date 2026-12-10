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

import json
import time
from typing import Dict, Mapping, Optional, Union, cast, overload

import radicale.item as radicale_item
from radicale.storage.database.base import CollectionBase


class CollectionPartMeta(CollectionBase):

    @overload
    def get_meta(self, key: None = None) -> Mapping[str, str]: ...

    @overload
    def get_meta(self, key: str) -> Optional[str]: ...

    def get_meta(self, key: Optional[str] = None
                 ) -> Union[Mapping[str, str], Optional[str]]:
        # reuse cached value while the storage is read-only
        if self._storage._lock.locked == "w" or self._meta_cache is None:
            row = self._storage._database.connect().execute(
                "SELECT props FROM collections WHERE path = ?",
                (self._path,)).fetchone()
            if row is None:
                temp_meta = {}
            else:
                try:
                    temp_meta = json.loads(row["props"])
                except ValueError as e:
                    raise RuntimeError(
                        "Failed to load properties of collection %r: %s" %
                        (self.path, e)) from e
            self._meta_cache = cast(
                Dict[str, str],
                radicale_item.check_and_sanitize_props(temp_meta))
        return self._meta_cache if key is None else self._meta_cache.get(key)

    def set_meta(self, props: Mapping[str, str]) -> None:
        connection = self._storage._database.connect()
        connection.execute(
            "INSERT INTO collections (path, props, modified_ns) "
            "VALUES (?, ?, ?) "
            "ON CONFLICT(path) DO UPDATE SET props = excluded.props, "
            "modified_ns = excluded.modified_ns",
            (self._path, json.dumps(props, sort_keys=True),
             time.time_ns()))
        self._meta_cache = dict(props)
