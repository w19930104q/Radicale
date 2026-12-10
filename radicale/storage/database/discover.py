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

import base64
import logging
import posixpath
from typing import Callable, ContextManager, Iterator, Optional, Set, cast

from radicale import pathutils, types
from radicale.log import logger
from radicale.storage import database
from radicale.storage.database.base import StorageBase


@types.contextmanager
def _null_child_context_manager(path: str,
                                href: Optional[str]) -> Iterator[None]:
    yield


class StoragePartDiscover(StorageBase):
    def discover(
            self, path: str, depth: str = "0",
            child_context_manager: Optional[
            Callable[[str, Optional[str]], ContextManager[None]]] = None,
            user_groups: Set[str] = set([])
            ) -> Iterator["types.CollectionOrItem"]:
        if logger.isEnabledFor(logging.DEBUG):
            logger.trace("storage/discover: path=%r depth=%r", path, depth)
        if child_context_manager is None:
            child_context_manager = _null_child_context_manager
        # Path should already be sanitized
        sane_path = pathutils.strip_path(path)
        attributes = sane_path.split("/") if sane_path else []

        connection = self._database.connect()
        href: Optional[str] = None
        # Check if the path leads to an item of an existing collection
        if attributes and not self._collection_exists(connection, sane_path):
            candidate_href = attributes[-1]
            parent_path = "/".join(attributes[:-1])
            if (pathutils.is_safe_filesystem_path_component(candidate_href)
                    and connection.execute(
                        "SELECT 1 FROM items WHERE collection_path = ? "
                        "AND href = ?",
                        (parent_path, candidate_href)).fetchone()
                    is not None):
                href = candidate_href
                attributes.pop()
            else:
                return
        elif not self._collection_exists(connection, sane_path):
            return

        sane_path = "/".join(attributes)
        collection = self._collection_class(
            cast(database.Storage, self),
            pathutils.unstrip_path(sane_path, True))

        if href:
            try:
                item = collection._get(href)
            except ValueError:
                return
            if item is not None:
                if len(item.serialize().encode(collection._encoding)) > (
                        self._max_resource_size):
                    return
                yield item
            return

        yield collection

        if depth == "0":
            return

        for item_href in collection._list():
            with child_context_manager(sane_path, item_href):
                try:
                    item = collection._get(item_href, verify_href=False)
                    if item is not None:
                        yield item
                except ValueError:
                    if child_context_manager != _null_child_context_manager:
                        # used by verify-storage
                        raise ValueError

        # Direct child collections
        child_prefix = sane_path + "/" if sane_path else ""
        rows = connection.execute(
            "SELECT path FROM collections "
            "WHERE substr(path, 1, ?) = ? "
            "AND instr(substr(path, ?), '/') = 0 ORDER BY path",
            (len(child_prefix), child_prefix,
             len(child_prefix) + 1)).fetchall()
        for row in rows:
            child_sane_path = row["path"]
            child_href = child_sane_path[len(child_prefix):]
            if not pathutils.is_safe_filesystem_path_component(child_href):
                if not child_href.startswith(".Radicale"):
                    logger.debug("Skipping collection %r in %r",
                                 child_href, sane_path)
                continue
            child_path = pathutils.unstrip_path(child_sane_path, True)
            with child_context_manager(child_sane_path, None):
                yield self._collection_class(
                    cast(database.Storage, self), child_path)

        if user_groups:
            if (not self._group_collections_folder or
                    not self._collection_exists(
                        connection, self._group_collections_folder)):
                if logger.isEnabledFor(logging.DEBUG):
                    logger.trace("searching for collection by user group "
                                 "skipped because base folder is missing")
                return
            if logger.isEnabledFor(logging.DEBUG):
                logger.trace("searching for collection by user group in "
                             "folder: %r", self._group_collections_folder)
            for group in user_groups:
                group_href = base64.b64encode(
                    group.encode("utf-8")).decode("ascii")
                group_sane_path = posixpath.join(
                    self._group_collections_folder, group_href)
                if not self._collection_exists(connection, group_sane_path):
                    if logger.isEnabledFor(logging.DEBUG):
                        logger.trace("searching for collection by user "
                                     "group=%r path=%r is not existing "
                                     "(skip)", group, group_sane_path)
                    continue
                child_path = "/" + group_sane_path + "/"
                if logger.isEnabledFor(logging.DEBUG):
                    logger.trace("searching for collection by user group "
                                 "with child_path: %r", child_path)
                with child_context_manager(group_sane_path, None):
                    yield self._collection_class(
                        cast(database.Storage, self), child_path)
