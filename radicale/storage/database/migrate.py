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
One-way migration of a multifilesystem storage into the database backend.

The item text is copied byte for byte from the files, so the etag derived
from the serialized content and everything a client downloads is identical
after the migration. The change history and the stored sync-token states
are imported as well, so existing sync tokens keep working.
"""

import json
import os
import pickle
from typing import Tuple

from radicale import pathutils
from radicale.log import logger

PROPS_FILE = ".Radicale.props"
CACHE_DIR = ".Radicale.cache"


def _cache_subfolder(root_folder: str, cache_folder: str,
                     collection_fs_path: str, subfolder: str) -> str:
    """Return the cache subfolder used for ``subfolder``.

    Mirrors ``StorageBase._get_collection_cache_subfolder`` of the
    multifilesystem backend: only an explicitly configured separate cache
    root moves a subfolder out of the collection directory.
    """
    # An empty cache folder means the cache lives inside the collection,
    # exactly like the multifilesystem backend's default.
    if not cache_folder:
        return os.path.join(collection_fs_path, CACHE_DIR, subfolder)
    relative = os.path.relpath(collection_fs_path, root_folder)
    return os.path.join(cache_folder, "collection-cache", relative,
                        CACHE_DIR, subfolder)


def migrate_filesystem_to_database(
        storage, filesystem_folder: str,
        filesystem_cache_folder: str = "") -> Tuple[int, int]:
    """Import every collection of a multifilesystem folder into the database.

    Returns a tuple ``(collections, items)`` with the number of imported
    collections and items. Raises ``ValueError`` when the database already
    contains data, to avoid silently mixing two storages together.
    """
    root_folder = os.path.join(filesystem_folder, "collection-root")
    cache_folder = filesystem_cache_folder
    connection = storage._database.connect()
    if connection.execute("SELECT 1 FROM collections LIMIT 1").fetchone():
        raise ValueError(
            "Refusing to migrate: the database %r already contains "
            "collections" % storage._database_url)
    if not os.path.isdir(root_folder):
        raise ValueError("The multifilesystem collection root %r does not "
                         "exist" % root_folder)

    collection_count = 0
    item_count = 0
    storage._database.init_schema()
    try:
        connection.execute("BEGIN")
        for dirpath, dirnames, filenames in os.walk(root_folder):
            # Cache and temporary directories are never collections or
            # items and must not be traversed as data.
            dirnames[:] = [
                name for name in dirnames
                if not name.startswith(".Radicale")]
            if PROPS_FILE not in filenames:
                continue
            sane_path = os.path.relpath(dirpath, root_folder)
            if sane_path == ".":
                # The root collection has no properties row on disk.
                continue
            sane_path = sane_path.replace(os.sep, "/")
            with open(os.path.join(dirpath, PROPS_FILE),
                      encoding="utf-8") as f:
                props_text = f.read()
            # Validate the JSON before writing anything.
            json.loads(props_text)
            props_mtime_ns = os.stat(
                os.path.join(dirpath, PROPS_FILE)).st_mtime_ns
            connection.execute(
                "INSERT INTO collections (path, props, modified_ns) "
                "VALUES (?, ?, ?)",
                (sane_path, props_text, props_mtime_ns))
            collection_count += 1

            for name in filenames:
                if name == PROPS_FILE or name.startswith(".Radicale"):
                    continue
                if not pathutils.is_safe_filesystem_path_component(name):
                    logger.debug("Skipping unsafe item %r in %r",
                                 name, sane_path)
                    continue
                with open(os.path.join(dirpath, name), "rb") as f:
                    raw = f.read()
                updated_ns = os.stat(
                    os.path.join(dirpath, name)).st_mtime_ns
                connection.execute(
                    "INSERT INTO items "
                    "(collection_path, href, text, updated_ns) "
                    "VALUES (?, ?, ?, ?)",
                    (sane_path, name, raw, updated_ns))
                item_count += 1

            _import_history(storage, connection, root_folder, cache_folder,
                            dirpath, sane_path)
            _import_sync_tokens(storage, connection, root_folder,
                                cache_folder, dirpath, sane_path)
        connection.execute("COMMIT")
    except Exception:
        connection.execute("ROLLBACK")
        raise
    logger.info("Migration of %r finished: %d collection(s), %d item(s)",
                filesystem_folder, collection_count, item_count)
    return collection_count, item_count


def _import_history(storage, connection, root_folder, cache_folder,
                    collection_fs_path, sane_path) -> None:
    history_folder = _cache_subfolder(
        root_folder, cache_folder, collection_fs_path, "history")
    if not os.path.isdir(history_folder):
        return
    for name in os.listdir(history_folder):
        if not pathutils.is_safe_filesystem_path_component(name):
            continue
        path = os.path.join(history_folder, name)
        if not os.path.isfile(path):
            continue
        try:
            with open(path, "rb") as f:
                etag, history_etag = pickle.load(f)
        except (OSError, pickle.UnpicklingError, ValueError, KeyError) as e:
            logger.warning("Skipping unreadable history entry %r: %s",
                           path, e)
            continue
        connection.execute(
            "INSERT INTO history "
            "(collection_path, href, etag, history_etag, updated_ns) "
            "VALUES (?, ?, ?, ?, ?)",
            (sane_path, name, etag, history_etag, os.stat(path).st_mtime_ns))


def _import_sync_tokens(storage, connection, root_folder, cache_folder,
                        collection_fs_path, sane_path) -> None:
    token_folder = _cache_subfolder(
        root_folder, cache_folder, collection_fs_path, "sync-token")
    if not os.path.isdir(token_folder):
        return
    for name in os.listdir(token_folder):
        token_path = os.path.join(token_folder, name)
        if not os.path.isfile(token_path):
            continue
        try:
            with open(token_path, "rb") as f:
                state = f.read()
            # Validate the pickle so a damaged token is skipped instead of
            # being carried over.
            pickle.loads(state)
        except (OSError, pickle.UnpicklingError, ValueError, KeyError) as e:
            logger.warning("Skipping unreadable sync token %r: %s",
                           token_path, e)
            continue
        connection.execute(
            "INSERT INTO sync_tokens "
            "(collection_path, token_name, state, updated_ns) "
            "VALUES (?, ?, ?, ?)",
            (sane_path, name, state, os.stat(token_path).st_mtime_ns))
