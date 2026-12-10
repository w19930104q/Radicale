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

import logging
import time
from typing import Iterable, Iterator, Optional, Tuple

import radicale.item as radicale_item
from radicale import pathutils
from radicale.log import logger
from radicale.storage.database.base import CollectionBase


class CollectionPartGet(CollectionBase):

    def _list(self) -> Iterator[str]:
        connection = self._storage._database.connect()
        rows = connection.execute(
            "SELECT href FROM items WHERE collection_path = ? "
            "ORDER BY rowid",
            (self._path,)).fetchall()
        for row in rows:
            href = row["href"]
            # Item names written by Radicale always pass this check. A row
            # imported from an unsafe name is ignored the same way the
            # multifilesystem backend ignores an unsafe file name.
            if not pathutils.is_safe_filesystem_path_component(href):
                if not href.startswith(".Radicale"):
                    logger.debug("Skipping item %r in %r", href, self.path)
                continue
            yield href

    def _get(self, href: str, verify_href: bool = True
             ) -> Optional[radicale_item.Item]:
        if logger.isEnabledFor(logging.DEBUG):
            logger.trace("storage/_get: href=%r", href)
        if verify_href and not pathutils.is_safe_filesystem_path_component(
                href):
            raise pathutils.UnsafePathError(href)
        connection = self._storage._database.connect()
        row = connection.execute(
            "SELECT text, updated_ns FROM items "
            "WHERE collection_path = ? AND href = ?",
            (self._path, href)).fetchone()
        if row is None:
            return None
        raw_text = bytes(row["text"])
        try:
            vobject_items = radicale_item.read_components(
                raw_text.decode(self._encoding))
            radicale_item.check_and_sanitize_items(
                vobject_items, tag=self.tag,
                max_vevent_rrule_occurrence=self._storage.
                _max_vevent_rrule_occurrence)
            vobject_item, = vobject_items
            temp_item = radicale_item.Item(
                collection=self, vobject_item=vobject_item)
        except Exception as e:
            if self._skip_broken_item:
                logger.warning("Skip broken item %r in %r: %s",
                               href, self.path, e)
                raise ValueError
            raise RuntimeError("Failed to load item %r in %r: %s" %
                               (href, self.path, e)) from e
        last_modified = time.strftime(
            "%a, %d %b %Y %H:%M:%S GMT",
            time.gmtime(row["updated_ns"] / 1e9))
        return radicale_item.Item(
            collection=self, href=href, last_modified=last_modified,
            etag=temp_item.etag, text=temp_item.serialize(),
            uid=temp_item.uid, name=temp_item.name,
            component_name=temp_item.component_name,
            time_range=temp_item.time_range)

    def get_multi(self, hrefs: Iterable[str]
                  ) -> Iterator[Tuple[str, Optional[radicale_item.Item]]]:
        for href in hrefs:
            if logger.isEnabledFor(logging.DEBUG):
                logger.trace("storage/get_multi: href=%r", href)
            if not pathutils.is_safe_filesystem_path_component(href):
                logger.debug("Unsafe href %r requested from storage", href)
                yield (href, None)
            else:
                try:
                    item = self._get(href, verify_href=False)
                except ValueError:
                    continue
                if (item is not None and
                        not self._within_size_limit(href, item)):
                    continue
                yield (href, item)

    def get_all(self) -> Iterator[radicale_item.Item]:
        for href in self._list():
            if logger.isEnabledFor(logging.DEBUG):
                logger.trace("storage/get_all: href=%r", href)
            try:
                item = self._get(href, verify_href=False)
            except ValueError:
                continue
            if item is not None:
                if not self._within_size_limit(href, item):
                    continue
                yield item

    def _within_size_limit(self, href: str,
                           item: radicale_item.Item) -> bool:
        if len(item.serialize().encode(self._encoding)) > (
                self._storage._max_resource_size):
            logger.warning(
                "Item skipped because size exceeds limit %d: %r in %r",
                self._storage._max_resource_size, href, self.path)
            return False
        return True
