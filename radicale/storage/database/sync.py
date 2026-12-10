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

import itertools
import logging
import pickle
import re
import time
from hashlib import sha256
from typing import Iterable, Tuple

from radicale.log import logger
from radicale.storage.database.base import CollectionBase
from radicale.storage.database.history import CollectionPartHistory

SYNC_TOKEN_PREFIX = "http://radicale.org/ns/sync/"


class CollectionPartSync(CollectionPartHistory, CollectionBase):

    def sync(self, old_token: str = "") -> Tuple[str, Iterable[str]]:
        # The sync token has the form http://radicale.org/ns/sync/TOKEN_NAME
        # where TOKEN_NAME is the sha256 hash of all history etags of present
        # and past items of the collection.
        def check_token_name(token_name: str) -> bool:
            if len(token_name) != 64:
                return False
            if not re.search("^[0-9a-f]{64}$", token_name):
                return False
            return True

        old_token_name = ""
        if old_token:
            # Extract the token name from the sync token
            if not old_token.startswith(SYNC_TOKEN_PREFIX):
                raise ValueError("Malformed token: %r" % old_token)
            old_token_name = old_token[len(SYNC_TOKEN_PREFIX):]
            if not check_token_name(old_token_name):
                raise ValueError("Malformed token: %r" % old_token)
        # Get the current state and sync-token of the collection.
        state = {}
        token_name_hash = sha256()
        if logger.isEnabledFor(logging.DEBUG):
            logger.trace("storage/sync")
        # Find the history of all existing and deleted items
        for href, item in itertools.chain(
                ((item.href, item) for item in self.get_all()),
                ((href, None) for href in self._get_deleted_history_hrefs())):
            assert href is not None
            history_etag = self._update_history_etag(href, item)
            state[href] = history_etag
            token_name_hash.update((href + "/" + history_etag).encode())
        token_name = token_name_hash.hexdigest()
        token = "%s%s" % (SYNC_TOKEN_PREFIX, token_name)
        if token_name == old_token_name:
            # Nothing changed
            return token, ()
        connection = self._storage._database.connect()
        old_state: dict[str, str] = {}
        if old_token_name:
            # load the old token state
            row = connection.execute(
                "SELECT state FROM sync_tokens "
                "WHERE collection_path = ? AND token_name = ?",
                (self._path, old_token_name)).fetchone()
            if row is None:
                raise ValueError("Token not found: %r" % old_token)
            try:
                old_state = pickle.loads(row["state"])
            except (pickle.UnpicklingError, ValueError, KeyError) as e:
                logger.warning(
                    "Failed to load stored sync token %r in %r: %s",
                    old_token_name, self.path, e, exc_info=True)
                # Delete the damaged token
                connection.execute(
                    "DELETE FROM sync_tokens "
                    "WHERE collection_path = ? AND token_name = ?",
                    (self._path, old_token_name))
                raise ValueError("Token not found: %r" % old_token)
        # write the new token state or update the modification time of
        # an existing token state
        now_ns = time.time_ns()
        existing = connection.execute(
            "SELECT token_name FROM sync_tokens "
            "WHERE collection_path = ? AND token_name = ?",
            (self._path, token_name)).fetchone()
        if existing is None:
            connection.execute(
                "INSERT INTO sync_tokens "
                "(collection_path, token_name, state, updated_ns) "
                "VALUES (?, ?, ?, ?)",
                (self._path, token_name, pickle.dumps(state), now_ns))
            self._clean_sync_tokens()
            self._clean_history()
        else:
            connection.execute(
                "UPDATE sync_tokens SET updated_ns = ? "
                "WHERE collection_path = ? AND token_name = ?",
                (now_ns, self._path, token_name))
        changes: list[str] = []
        # Find all new, changed and deleted (that are still in the history)
        # items
        for href, history_etag in state.items():
            if history_etag != old_state.get(href):
                changes.append(href)
        # Find all deleted items that are no longer in the current state
        for href, history_etag in old_state.items():
            if href not in state:
                changes.append(href)
        return token, changes

    def _clean_sync_tokens(self) -> None:
        connection = self._storage._database.connect()
        # Delete all expired sync-token states of the collection. An age of
        # zero expires every token, including the one just written.
        if self._max_sync_token_age > 0:
            age_limit_ns = (time.time() - self._max_sync_token_age) * 1e9
            connection.execute(
                "DELETE FROM sync_tokens "
                "WHERE collection_path = ? AND updated_ns < ?",
                (self._path, age_limit_ns))
        else:
            connection.execute(
                "DELETE FROM sync_tokens WHERE collection_path = ?",
                (self._path,))
