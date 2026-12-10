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
from typing import Dict, Iterable, List, Optional, Tuple, cast

import radicale.item as radicale_item
from radicale import pathutils
from radicale.log import logger
from radicale.storage import database
from radicale.storage.database.base import StorageBase


class StoragePartCreateCollection(StorageBase):
    def create_collection(self, href: str,
                          items: Optional[Iterable[radicale_item.Item]] = None,
                          props=None
                          ) -> Tuple["database.Collection",
                                     Dict[str, radicale_item.Item],
                                     List[str]]:
        # Path should already be sanitized
        sane_path = pathutils.strip_path(href)
        logger.debug("Create collection: %r", sane_path)
        now_ns = time.time_ns()
        item_list = list(items) if items is not None else []

        try:
            with self._database.transaction() as connection:
                self._ensure_ancestors(connection, sane_path)
                if not props:
                    connection.execute(
                        "INSERT OR IGNORE INTO collections "
                        "(path, props, modified_ns) VALUES (?, '{}', ?)",
                        (sane_path, now_ns))
                    return self._collection_class(
                        cast(database.Storage, self),
                        pathutils.unstrip_path(sane_path, True)), {}, []

                existing_collection = self._collection_class(
                    cast(database.Storage, self),
                    pathutils.unstrip_path(sane_path, True))
                existed = connection.execute(
                    "SELECT 1 FROM collections WHERE path = ?",
                    (sane_path,)).fetchone() is not None

                replaced_items: Dict[str, radicale_item.Item] = {}
                if existed:
                    # The old hrefs decide which items are replaced and
                    # which are new.
                    old_hrefs = set(existing_collection._list())
                    for item_href, old_item in (
                            existing_collection.get_multi(old_hrefs)):
                        if old_item is not None:
                            replaced_items[item_href] = old_item

                # Replace the collection and all of its items atomically.
                connection.execute(
                    "DELETE FROM collections WHERE path = ?", (sane_path,))
                connection.execute(
                    "INSERT INTO collections (path, props, modified_ns) "
                    "VALUES (?, ?, ?)",
                    (sane_path, json.dumps(props, sort_keys=True), now_ns))
                if item_list:
                    if props.get("tag") == "VCALENDAR":
                        existing_collection._upload_all_nonatomic(
                            item_list, suffix=".ics")
                    elif props.get("tag") == "VADDRESSBOOK":
                        existing_collection._upload_all_nonatomic(
                            item_list, suffix=".vcf")
                if not existed:
                    new_item_hrefs = list(existing_collection._list())
                else:
                    uploaded_hrefs = {item.href for item in item_list
                                      if item.href}
                    new_item_hrefs = [
                        href for href in uploaded_hrefs
                        if href not in replaced_items]
        except Exception as e:
            raise ValueError("Failed to create collection %r: %s" %
                             (href, e)) from e

        return existing_collection, replaced_items, new_item_hrefs
