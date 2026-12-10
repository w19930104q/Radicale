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
Tests for the database storage backend.

The request-level suite from ``test_base`` is reused unchanged so the
database backend exposes the same CalDAV/CardDAV behavior as the
multifilesystem backend. The only skipped tests are the ones that write a
file directly into the multifilesystem collection folder and therefore
cannot apply to a database.
"""

import json
import os
import weakref
from typing import ClassVar, List, cast

import pytest

import radicale.item as radicale_item
from radicale import storage
from radicale.storage import BaseStorage
from radicale.storage import database as database_storage
from radicale.tests.helpers import get_file_content
from radicale.tests.test_base import TestBaseRequests as _TestBaseRequests

# These tests bypass the storage API and write a file into the
# multifilesystem collection-root, so they are filesystem specific.
_FILESYSTEM_ONLY_TESTS = frozenset({
    "test_report_direct_write_item_ok",
    "test_report_direct_write_item_broken_exception",
    "test_report_direct_write_item_broken_skip",
})


def _close_database(test_instance) -> None:
    # A single test can build more than one Application (and therefore
    # more than one storage) through repeated configure() calls. Close all
    # database storages created during the test so their SQLite file
    # descriptors are released.
    for backend in list(_DATABASE_STORAGES):
        backend.close()
    _DATABASE_STORAGES.clear()


_DATABASE_STORAGES: "weakref.WeakSet[database_storage.Storage]" = (
    weakref.WeakSet())


class _TrackingStorage(database_storage.Storage):
    """Database storage that registers itself for test teardown cleanup."""

    def __init__(self, configuration) -> None:
        super().__init__(configuration)
        _DATABASE_STORAGES.add(self)


class TestDatabaseStorage(_TestBaseRequests):
    """Run the complete request-level suite against the database backend."""

    full_sync_token_support: ClassVar[bool] = True

    def setup_method(self) -> None:
        _TestBaseRequests.setup_method(cast(_TestBaseRequests, self))
        self.configure({"storage": {"type": _TrackingStorage}})

    def teardown_method(self) -> None:
        _close_database(self)
        _TestBaseRequests.teardown_method(self)


# Skip the filesystem-only tests for the database backend without touching
# the shared request suite.
for _name in _FILESYSTEM_ONLY_TESTS:
    setattr(TestDatabaseStorage, _name,
            pytest.mark.skip(
                reason="writes directly into the multifilesystem folder")(
                    getattr(_TestBaseRequests, _name)))


class TestDatabaseMigration(_TestBaseRequests):
    """Migration of a multifilesystem folder into the database backend."""

    def setup_method(self) -> None:
        _TestBaseRequests.setup_method(cast(_TestBaseRequests, self))
        # Start with a multifilesystem storage that is populated below.
        self.configure({"storage": {"type": "multifilesystem"}})
        self._extra_storages: List[BaseStorage] = []

    def teardown_method(self) -> None:
        _close_database(self)
        for extra_storage in self._extra_storages:
            if isinstance(extra_storage, database_storage.Storage):
                extra_storage.close()
        _TestBaseRequests.teardown_method(self)

    def _load_storage(self):
        loaded = storage.load(self.configuration)
        self._extra_storages.append(loaded)
        return loaded

    def _populate_filesystem(self):
        calendar_path = "/calendar.ics/"
        self.mkcalendar(calendar_path)
        event = get_file_content("event1.ics")
        self.put(calendar_path + "event1.ics", event)
        second_event = get_file_content("event2.ics")
        self.put(calendar_path + "event2.ics", second_event)
        addressbook_path = "/contacts.vcf/"
        self.create_addressbook(addressbook_path)
        contact = get_file_content("contact1.vcf")
        self.put(addressbook_path + "contact1.vcf", contact)
        # Force the history and sync-token caches to be written.
        fs_storage = self._load_storage()
        with fs_storage.acquire_lock("r"):
            collection = next(iter(fs_storage.discover(calendar_path)))
            fs_token, _ = collection.sync("")
        return fs_token

    def _snapshot_filesystem(self):
        root = os.path.join(self.colpath, "collection-root")
        snapshot = {}
        for dirpath, _dirnames, filenames in os.walk(root):
            for filename in filenames:
                full_path = os.path.join(dirpath, filename)
                relative = os.path.relpath(full_path, root)
                if os.path.join(".Radicale.cache", "item") in relative:
                    continue
                with open(full_path, "rb") as f:
                    snapshot[relative] = f.read()
        return root, snapshot

    def test_migration_is_byte_identical_and_keeps_sync_token(self) -> None:
        fs_token = self._populate_filesystem()
        root, snapshot = self._snapshot_filesystem()

        # Reconfigure the same folder to use the database backend.
        self.configure({"storage": {"type": _TrackingStorage}})
        db_storage = self._load_storage()
        with db_storage.acquire_lock("w"):
            collections, items = db_storage.migrate_from_filesystem()
        assert collections == 2
        assert items == 3

        with db_storage.acquire_lock("r"):
            calendar = next(iter(db_storage.discover("/calendar.ics/")))
            addressbook = next(iter(db_storage.discover("/contacts.vcf/")))

            event = calendar._get("event1.ics", verify_href=False)
            assert event is not None
            assert event.serialize().encode() == snapshot[
                os.path.join("calendar.ics", "event1.ics")]
            second = calendar._get("event2.ics", verify_href=False)
            assert second is not None
            assert second.serialize().encode() == snapshot[
                os.path.join("calendar.ics", "event2.ics")]
            contact = addressbook._get("contact1.vcf", verify_href=False)
            assert contact is not None
            assert contact.serialize().encode() == snapshot[
                os.path.join("contacts.vcf", "contact1.vcf")]

            with open(os.path.join(root, "calendar.ics",
                                   ".Radicale.props"), "rb") as f:
                assert dict(calendar.get_meta()) == json.loads(f.read())

            # The sync token derived from the imported history is identical
            # and the old token can still be reused for an incremental sync.
            db_token, _ = calendar.sync("")
            assert db_token == fs_token
            reused_token, changes = calendar.sync(fs_token)
            assert reused_token == fs_token
            assert list(changes) == []

            assert db_storage.verify()

    def test_migration_twice_is_rejected(self) -> None:
        self._populate_filesystem()
        self.configure({"storage": {"type": _TrackingStorage}})
        db_storage = self._load_storage()
        with db_storage.acquire_lock("w"):
            db_storage.migrate_from_filesystem()
            with pytest.raises(ValueError):
                db_storage.migrate_from_filesystem()

    def test_migrated_data_is_served_over_http(self) -> None:
        self._populate_filesystem()
        self.configure({"storage": {"type": _TrackingStorage}})
        db_storage = self._load_storage()
        with db_storage.acquire_lock("w"):
            db_storage.migrate_from_filesystem()
        # The same requests now succeed against the migrated database.
        status, answer = self.get("/calendar.ics/event1.ics")
        assert status == 200
        assert "BEGIN:VCALENDAR" in answer
        status, answer = self.get("/contacts.vcf/contact1.vcf")
        assert status == 200
        assert "BEGIN:VCARD" in answer
        self.propfind("/calendar.ics/")


class TestDatabaseStorageSemantics(_TestBaseRequests):
    """Backend-specific edge cases that the shared request suite does not
    cover. These use the storage API directly."""

    def setup_method(self) -> None:
        _TestBaseRequests.setup_method(cast(_TestBaseRequests, self))
        self.configure({"storage": {"type": _TrackingStorage}})

    def teardown_method(self) -> None:
        _close_database(self)
        _TestBaseRequests.teardown_method(self)

    def _storage(self):
        return self.application._storage

    def test_self_move_keeps_item(self) -> None:
        self.mkcalendar("/calendar.ics/")
        event = get_file_content("event1.ics")
        self.put("/calendar.ics/event1.ics", event)
        backend = self._storage()
        with backend.acquire_lock("w"):
            collection = next(iter(backend.discover("/calendar.ics/")))
            item = collection._get("event1.ics")
            backend.move(item, collection, "event1.ics")
            assert list(collection._list()) == ["event1.ics"]

    def test_same_collection_move_overwrites_existing_href(self) -> None:
        # At the storage layer a rename onto an existing href must overwrite
        # it, matching os.replace on the multifilesystem backend instead of
        # raising the items unique-constraint error.
        backend = self._storage()
        with backend.acquire_lock("w"):
            backend.create_collection(
                "/calendar.ics/", props={"tag": "VCALENDAR"})
            collection = next(iter(
                backend.discover("/calendar.ics/")))
            text = get_file_content("event1.ics")
            for href, uid in (("a.ics", "uid-a"), ("b.ics", "uid-b")):
                component = radicale_item.read_components(
                    text.replace("UID:event1", "UID:" + uid))
                radicale_item.check_and_sanitize_items(
                    component, tag="VCALENDAR",
                    max_vevent_rrule_occurrence=backend.
                    _max_vevent_rrule_occurrence)
                collection.upload(
                    href,
                    radicale_item.Item(
                        collection=collection,
                        vobject_item=component[0]))
            backend.move(collection._get("a.ics"), collection, "b.ics")
            assert list(collection._list()) == ["b.ics"]

    def test_like_wildcard_in_collection_path_is_literal(self) -> None:
        backend = self._storage()
        with backend.acquire_lock("w"):
            backend.create_collection(
                "/u_x/calendar.ics/", props={"tag": "VCALENDAR"})
            backend.create_collection(
                "/uax/calendar.ics/", props={"tag": "VCALENDAR"})
            target = backend._collection_class(backend, "/u_x/")
            target.delete()
            remaining = {
                row["path"] for row in backend._database.connect().execute(
                    "SELECT path FROM collections")}
            assert "u_x/calendar.ics" not in remaining
            assert "uax/calendar.ics" in remaining

    def test_intermediate_collections_are_discoverable(self) -> None:
        backend = self._storage()
        with backend.acquire_lock("w"):
            backend.create_collection(
                "/user/sub/calendar.ics/",
                props={"tag": "VCALENDAR"})
            discovered = {
                item.path for item in backend.discover("/user/", "1")
                if isinstance(item, storage.BaseCollection)}
            assert "user" in discovered
            assert "user/sub" in discovered
            # Depth 1 only exposes direct children, not grandchildren.
            deeper = {
                item.path for item in backend.discover("/user/sub/", "1")
                if isinstance(item, storage.BaseCollection)}
            assert "user/sub/calendar.ics" in deeper

    def test_empty_collection_last_modified_is_stable(self) -> None:
        self.mkcalendar("/calendar.ics/")
        backend = self._storage()
        with backend.acquire_lock("r"):
            collection = next(iter(backend.discover("/calendar.ics/")))
            assert collection.last_modified == collection.last_modified

    def test_move_collection_materializes_destination_parents(self) -> None:
        self.mkcalendar("/calendar.ics/")
        event = get_file_content("event1.ics")
        self.put("/calendar.ics/event1.ics", event)
        backend = self._storage()
        with backend.acquire_lock("w"):
            collection = next(iter(backend.discover("/calendar.ics/")))
            backend.move_collection(collection, "/deep/nested/calendar.ics/")
            discovered = {
                item.path for item in backend.discover("/deep/", "1")
                if isinstance(item, storage.BaseCollection)}
            assert "deep" in discovered
            assert "deep/nested" in discovered
            deeper = {
                item.path for item
                in backend.discover("/deep/nested/", "1")
                if isinstance(item, storage.BaseCollection)}
            assert "deep/nested/calendar.ics" in deeper
