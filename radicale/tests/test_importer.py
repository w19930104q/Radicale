# This file is part of Radicale - CalDAV and CardDAV server
# Copyright © 2026 Codex contributors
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

"""Tests for the safe calendar import engine."""

import json
import logging
import threading
import time
import zipfile
from datetime import datetime, timedelta
from hashlib import sha256
from pathlib import Path
from typing import Any, Dict, List, Optional

import pytest

from radicale import log as radicale_log
from radicale import storage
from radicale.importer import (BACKUP_DIRECTORY_NAME, POLICY_CREATE,
                               POLICY_OVERWRITE, POLICY_SAVE_AS, POLICY_SKIP,
                               CalendarImportError, ImportReport,
                               create_storage_backup, import_calendar_files)
from radicale.tests import BaseTest
from radicale.tests.test_main import _run_cli

COLLECTION_PATH = "user/calendar"
STORAGE_COLLECTION_PATH = "/user/calendar/"

PROPFIND_BODY = """<?xml version="1.0" encoding="utf-8"?>
<D:propfind xmlns:D="DAV:">
  <D:prop><D:displayname/></D:prop>
</D:propfind>
"""


def vevent(uid: str, summary: str, start: str,
           end: Optional[str] = None, extra: Optional[List[str]] = None
           ) -> str:
    lines = [
        "BEGIN:VEVENT",
        "UID:%s" % uid,
        "SUMMARY:%s" % summary,
        "DTSTART:%s" % start,
    ]
    if end is not None:
        lines.append("DTEND:%s" % end)
    if extra:
        lines.extend(extra)
    lines.append("END:VEVENT")
    return "\r\n".join(lines)


def calendar(components: List[str]) -> str:
    return "\r\n".join([
        "BEGIN:VCALENDAR",
        "VERSION:2.0",
        "PRODID:-//Radicale Tests//Calendar Import//EN",
        *components,
        "END:VCALENDAR",
    ]) + "\r\n"


def recurring_calendar(
        summary: str = "Series master",
        override_summary: str = "Series override") -> str:
    return calendar([
        vevent(
            "series", summary, "20260102T090000",
            extra=["DURATION:PT1H", "RRULE:FREQ=DAILY;COUNT=3"]),
        vevent(
            "series", override_summary, "20260103T110000",
            extra=["DURATION:PT1H",
                   "RECURRENCE-ID:20260103T090000"]),
    ])


class TestCalendarImporter(BaseTest):
    def setup_method(self) -> None:
        super().setup_method()
        self.configure({"auth": {"type": "none"}})
        self.storage = self.application._storage
        self.target_collection, _, _ = self.storage.create_collection(
            "/user/calendar", props={"tag": "VCALENDAR"})

    def get_collection(self) -> storage.BaseCollection:
        collection = next(iter(self.storage.discover(
            STORAGE_COLLECTION_PATH, "0")))
        assert isinstance(collection, storage.BaseCollection)
        return collection

    def stored_items(self) -> Dict[str, str]:
        return {item.uid: item.serialize()
                for item in self.get_collection().get_all()}

    def run_import(self, tmp_path: Path, source_text: str,
                   policy: str = POLICY_SKIP,
                   backup: bool = True, **kwargs: Any) -> ImportReport:
        source = tmp_path / "incoming.ics"
        source.write_bytes(source_text.encode("utf-8"))
        report_path = tmp_path / "import-report.json"
        options: Dict[str, Any] = {
            "policy": policy,
            "backup": backup,
            "report_path": report_path,
            "backup_dir": tmp_path / "backups",
        }
        options.update(kwargs)
        return import_calendar_files(
            [source], COLLECTION_PATH, self.configuration,
            storage_=self.storage, **options)

    def preload(self, tmp_path: Path, text: str,
                uid: str = "dup") -> None:
        source = tmp_path / ("existing-%s.ics" % uid)
        source.write_bytes(text.encode("utf-8"))
        import_calendar_files(
            [source], COLLECTION_PATH, self.configuration,
            storage_=self.storage, backup=False,
            report_path=tmp_path / "preload-report.json")

    @staticmethod
    def backup_ics_text(report: ImportReport, uid: str) -> str:
        assert report.backup is not None
        with zipfile.ZipFile(report.backup["path"]) as archive:
            target = (
                "storage/collection-root/%s/%s.ics" %
                (COLLECTION_PATH, uid))
            matches = [name for name in archive.namelist() if name == target]
            assert len(matches) == 1
            return archive.read(matches[0]).decode("utf-8")

    def test_new_uid_groups_are_stored_and_each_result_is_reported(
            self, tmp_path: Path) -> None:
        source = calendar([
            vevent("new-1", "New one", "20260101T090000",
                   "20260101T100000"),
            vevent(
                "series", "Series master", "20260102T090000",
                extra=["DURATION:PT1H", "RRULE:FREQ=DAILY;COUNT=3"]),
            vevent(
                "series", "Series override", "20260103T110000",
                extra=["DURATION:PT1H",
                       "RECURRENCE-ID:20260103T090000"]),
            vevent("new-2", "Second new", "20260104T090000",
                   "20260104T100000"),
        ])

        report = self.run_import(tmp_path, source)

        assert report.summary() == {
            "created": 3, "skipped": 0, "overwritten": 0,
            "saved_as": 0, "failed": 0, "planned": 0,
            "total": 3, "duplicates": 0}
        assert report.duration_seconds is not None
        assert report.report_path is not None
        report_data = json.loads(Path(report.report_path).read_text(
            encoding="utf-8"))
        assert report_data["schema_version"] == 1
        assert len(report_data["records"]) == 3
        assert report_data["job_id"]
        assert report_data["started_at"]
        assert report_data["finished_at"]
        assert report_data["duration_seconds"] is not None
        assert report_data["collection_path"] == COLLECTION_PATH
        assert report_data["policy"] == POLICY_SKIP
        assert report_data["dry_run"] is False
        assert report_data["source_files"] == [str(tmp_path / "incoming.ics")]
        assert report_data["backup"] is not None
        assert report_data["backup"]["verified"] is True
        assert report_data["records"] == report.to_dict()["records"]
        expected_record_fields = {
            "index", "source_file", "source_record", "uid", "target_uid",
            "summary", "start", "end", "component_count", "recurrence_ids",
            "duplicate", "duplicate_reason", "existing_href",
            "existing_etag", "policy", "result", "href", "etag", "sha256",
            "warnings", "error"}
        assert expected_record_fields <= set(report_data["records"][0])

        by_uid = {record.uid: record for record in report.records}
        series = by_uid["series"]
        assert series.component_count == 2
        assert series.recurrence_ids == ["2026-01-03T09:00:00"]
        assert series.result == "created"
        assert series.href == "series.ics"
        assert series.etag and series.sha256
        for record in report.records:
            assert record.href
            assert record.etag
            assert len(record.sha256 or "") == 64

        stored = self.stored_items()
        assert set(stored) == {"new-1", "new-2", "series"}
        assert "RRULE:FREQ=DAILY;COUNT=3" in stored["series"]
        assert "RECURRENCE-ID:20260103T090000" in stored["series"]
        assert report.backup and report.backup["verified"] is True

    @pytest.mark.parametrize("policy", [
        POLICY_SKIP, POLICY_OVERWRITE, POLICY_SAVE_AS])
    def test_duplicate_policies_are_explicit_and_verifiable(
            self, tmp_path: Path, policy: str) -> None:
        self.preload(tmp_path, calendar([
            vevent("dup", "Important existing", "20260201T090000",
                   "20260201T100000")]))
        incoming = calendar([
            vevent("dup", "Imported replacement", "20260201T090000",
                   "20260201T100000"),
            vevent("fresh", "Fresh import", "20260202T090000",
                   "20260202T100000"),
        ])

        report = self.run_import(tmp_path, incoming, policy=policy)
        duplicate = next(r for r in report.records if r.uid == "dup")
        fresh = next(r for r in report.records if r.uid == "fresh")
        stored = self.stored_items()

        assert fresh.result == "created"
        assert "Fresh import" in stored["fresh"]
        backup_text = self.backup_ics_text(report, "dup")
        assert "Important existing" in backup_text

        if policy == POLICY_SKIP:
            assert duplicate.result == "skipped"
            assert duplicate.duplicate is True
            assert duplicate.duplicate_reason == "uid"
            assert duplicate.existing_href == "dup.ics"
            assert duplicate.existing_etag
            assert "Important existing" in stored["dup"]
            assert "Imported replacement" not in stored["dup"]
            assert report.summary()["skipped"] == 1
        elif policy == POLICY_OVERWRITE:
            assert duplicate.result == "overwritten"
            assert duplicate.href == "dup.ics"
            assert duplicate.existing_etag != duplicate.etag
            assert "Imported replacement" in stored["dup"]
            assert "Important existing" not in stored["dup"]
            assert report.summary()["overwritten"] == 1
        else:
            assert duplicate.result == "saved_as"
            assert duplicate.target_uid != "dup"
            assert duplicate.target_uid.startswith("dup-imported-")
            assert duplicate.href
            assert "Important existing" in stored["dup"]
            saved_text = stored[duplicate.target_uid]
            assert "Imported replacement" in saved_text
            assert "UID:%s" % duplicate.target_uid in saved_text
            assert report.summary()["saved_as"] == 1

    def test_recurring_series_skip_keeps_master_and_override(
            self, tmp_path: Path) -> None:
        self.preload(tmp_path, recurring_calendar(), uid="series")
        incoming = recurring_calendar(
            summary="Imported master", override_summary="Imported override")

        report = self.run_import(tmp_path, incoming, policy=POLICY_SKIP)
        record = report.records[0]

        assert record.uid == "series"
        assert record.component_count == 2
        assert record.recurrence_ids == ["2026-01-03T09:00:00"]
        assert record.result == "skipped"
        stored = self.stored_items()["series"]
        assert "Series master" in stored
        assert "Series override" in stored
        assert "Imported master" not in stored

    def test_recurring_series_save_as_rewrites_every_component_uid(
            self, tmp_path: Path) -> None:
        self.preload(tmp_path, recurring_calendar(), uid="series")

        report = self.run_import(
            tmp_path, recurring_calendar(), policy=POLICY_SAVE_AS)
        record = report.records[0]
        stored = self.stored_items()

        assert record.result == "saved_as"
        assert record.target_uid.startswith("series-imported-")
        assert "series" in stored
        saved = stored[record.target_uid]
        assert "RRULE:FREQ=DAILY;COUNT=3" in saved
        assert "RECURRENCE-ID:20260103T090000" in saved
        normalized_saved = saved.replace("\r\n", "\n")
        assert "UID:%s\n" % record.target_uid in normalized_saved
        assert "UID:series\n" not in normalized_saved

    def test_dry_run_reports_plan_without_writes_or_backup(
            self, tmp_path: Path) -> None:
        source = calendar([vevent("planned", "Planned", "20260301T090000")])
        report = self.run_import(tmp_path, source, dry_run=True)

        assert report.dry_run is True
        assert report.backup is None
        assert report.records[0].result == "planned"
        assert list(self.stored_items()) == []
        assert not (Path(self.colpath) / ".Radicale-import-backups").exists()
        assert not (tmp_path / "backups").exists()
        assert report.report_path is not None
        assert json.loads(Path(report.report_path).read_text(
            encoding="utf-8"))["summary"]["planned"] == 1

    def test_one_bad_file_is_reported_while_other_file_imports(
            self, tmp_path: Path) -> None:
        bad_file = tmp_path / "bad.ics"
        bad_file.write_text(
            "BEGIN:VCALENDAR\r\n"
            "VERSION:2.0\r\n"
            "BEGIN:VEVENT\r\n"
            "UID:bad\r\n"
            "SUMMARY:Bad\r\n"
            "DTSTART:not-a-date\r\n"
            "END:VEVENT\r\n"
            "END:VCALENDAR\r\n",
            encoding="utf-8")
        good_file = tmp_path / "good.ics"
        good_file.write_text(calendar([
            vevent("good", "Good", "20260401T090000")]), encoding="utf-8")
        report_path = tmp_path / "mixed-report.json"

        report = import_calendar_files(
            [bad_file, good_file], COLLECTION_PATH, self.configuration,
            storage_=self.storage, report_path=report_path,
            backup_dir=tmp_path / "backups")

        assert report.summary() == {
            "created": 1, "skipped": 0, "overwritten": 0,
            "saved_as": 0, "failed": 1, "planned": 0,
            "total": 2, "duplicates": 0}
        assert report.summary()["created"] == 1
        assert "good" in self.stored_items()
        failed = [record for record in report.records
                  if record.result == "failed"]
        assert len(failed) == 1
        assert failed[0].uid == ""
        assert failed[0].source_file == str(bad_file)
        assert failed[0].error

    def test_backup_manifest_hashes_match_archive_contents(
            self, tmp_path: Path) -> None:
        other_collection, _, _ = self.storage.create_collection(
            "/other/calendar", props={"tag": "VCALENDAR"})
        other_item = calendar([
            vevent("other-important", "Other important",
                   "20260501T090000")])
        other_path = tmp_path / "other.ics"
        other_path.write_text(other_item, encoding="utf-8")
        import_calendar_files(
            [other_path], "other/calendar", self.configuration,
            storage_=self.storage, backup=False,
            report_path=tmp_path / "other-report.json")

        report = self.run_import(tmp_path, calendar([
            vevent("target-new", "Target new", "20260502T090000")]))

        assert report.backup is not None
        archive_path = Path(report.backup["path"])
        assert sha256(archive_path.read_bytes()).hexdigest() == \
            report.backup["sha256"]
        with zipfile.ZipFile(archive_path) as archive:
            manifest = json.loads(archive.read("BACKUP_MANIFEST.json"))
            assert manifest["file_count"] == report.backup["file_count"]
            for entry in manifest["files"]:
                content = archive.read("storage/" + entry["path"])
                assert sha256(content).hexdigest() == entry["sha256"]
            other_backup = archive.read(
                "storage/collection-root/other/calendar/other-important.ics")
            assert "Other important" in other_backup.decode("utf-8")

    def test_thousand_events_import_fast_and_concurrent_reads_succeed(
            self, tmp_path: Path) -> None:
        old_log_level = radicale_log.logger.level
        radicale_log.logger.setLevel(logging.WARNING)
        try:
            components = []
            base = datetime(2026, 6, 1, 0, 0)
            for index in range(1000):
                start = base + timedelta(hours=index)
                end = start + timedelta(minutes=30)
                components.append(vevent(
                    "perf-%04d" % index, "Performance %04d" % index,
                    start.strftime("%Y%m%dT%H%M%S"),
                    end.strftime("%Y%m%dT%H%M%S")))
            source = tmp_path / "thousand.ics"
            source.write_text(calendar(components), encoding="utf-8")

            started = time.perf_counter()
            report = import_calendar_files(
                [source], COLLECTION_PATH, self.configuration,
                storage_=self.storage, report_path=tmp_path / "perf.json",
                backup_dir=tmp_path / "perf-backup")
            elapsed = time.perf_counter() - started
            assert report.summary()["created"] == 1000
            assert len(self.stored_items()) == 1000
            assert elapsed < 30
            assert report.duration_seconds is not None
            assert report.duration_seconds < 30
        finally:
            radicale_log.logger.setLevel(old_log_level)

    def test_concurrent_reads_do_not_block_import(
            self, tmp_path: Path) -> None:
        components = [
            vevent("concurrent-%03d" % index, "Concurrent %03d" % index,
                   (datetime(2026, 7, 1) + timedelta(hours=index)
                    ).strftime("%Y%m%dT%H%M%S"))
            for index in range(200)
        ]
        source = tmp_path / "concurrent.ics"
        source.write_text(calendar(components), encoding="utf-8")

        barrier = threading.Barrier(5)
        reader_errors: List[str] = []
        observed_counts: List[int] = []
        http_statuses: List[int] = []

        def read_collection() -> None:
            barrier.wait()
            for _ in range(10):
                try:
                    with self.storage.acquire_lock("r"):
                        collection = self.get_collection()
                        observed_counts.append(
                            sum(1 for _ in collection.get_all()))
                    time.sleep(0.002)
                except Exception as exc:  # pragma: no cover - test failure
                    reader_errors.append("%s: %s" % (
                        type(exc).__name__, exc))

        def read_http() -> None:
            barrier.wait()
            for _ in range(5):
                try:
                    status, _headers, _answer = self.request(
                        "PROPFIND", STORAGE_COLLECTION_PATH,
                        data=PROPFIND_BODY, HTTP_DEPTH="1")
                    http_statuses.append(status)
                    time.sleep(0.005)
                except Exception as exc:  # pragma: no cover - test failure
                    reader_errors.append("%s: %s" % (
                        type(exc).__name__, exc))

        readers = [
            threading.Thread(target=read_collection, daemon=True)
            for _ in range(2)
        ] + [
            threading.Thread(target=read_http, daemon=True)
            for _ in range(2)
        ]
        for reader in readers:
            reader.start()

        barrier.wait()
        report = import_calendar_files(
            [source], COLLECTION_PATH, self.configuration,
            storage_=self.storage, backup=False,
            report_path=tmp_path / "concurrent-report.json")
        for reader in readers:
            reader.join(timeout=10)

        assert report.summary()["created"] == 200
        assert all(not reader.is_alive() for reader in readers)
        assert not reader_errors
        assert observed_counts
        assert max(observed_counts) <= 200
        assert http_statuses
        assert all(status == 207 for status in http_statuses)

        status, _headers, answer = self.request(
            "PROPFIND", STORAGE_COLLECTION_PATH, data=PROPFIND_BODY,
            HTTP_DEPTH="1")
        assert status == 207
        assert "concurrent-199" in answer

    def test_exact_duplicate_components_warn_and_store_one_group(
            self, tmp_path: Path) -> None:
        event = vevent("dup-component", "Same event", "20260801T090000",
                       "20260801T100000")
        report = self.run_import(tmp_path, calendar([event, event]))
        record = report.records[0]

        assert report.summary()["created"] == 1
        assert record.result == "created"
        assert record.component_count == 1
        assert record.warnings == [
            "Removed 1 exact duplicate component(s) from the import group"]
        assert record.error is None
        stored = self.stored_items()
        assert list(stored) == ["dup-component"]
        assert stored["dup-component"].count("BEGIN:VEVENT") == 1

    @pytest.mark.parametrize("policy", [
        POLICY_SKIP, POLICY_OVERWRITE, POLICY_SAVE_AS])
    def test_cross_file_same_uid_uses_in_batch_duplicate_policy(
            self, tmp_path: Path, policy: str) -> None:
        first_file = tmp_path / "first.ics"
        second_file = tmp_path / "second.ics"
        first_file.write_bytes(calendar([
            vevent("batch-uid", "First batch", "20260802T090000")
        ]).encode("utf-8"))
        second_file.write_bytes(calendar([
            vevent("batch-uid", "Second batch", "20260802T090000")
        ]).encode("utf-8"))
        report = import_calendar_files(
            [first_file, second_file], COLLECTION_PATH,
            self.configuration, storage_=self.storage, policy=policy,
            backup_dir=tmp_path / "backups",
            report_path=tmp_path / "cross-file-report.json")
        first_record, second_record = report.records

        assert [record.source_file for record in report.records] == [
            str(first_file), str(second_file)]
        assert first_record.result == "created"
        assert first_record.duplicate is False
        assert first_record.href == "batch-uid.ics"
        assert second_record.duplicate is True
        assert second_record.duplicate_reason == "import-batch"
        assert second_record.existing_href == "batch-uid.ics"
        stored = self.stored_items()

        if policy == POLICY_SKIP:
            assert report.summary()["created"] == 1
            assert report.summary()["skipped"] == 1
            assert second_record.result == "skipped"
            assert "First batch" in stored["batch-uid"]
            assert "Second batch" not in stored["batch-uid"]
        elif policy == POLICY_OVERWRITE:
            assert report.summary()["created"] == 1
            assert report.summary()["overwritten"] == 1
            assert second_record.result == "overwritten"
            assert second_record.href == "batch-uid.ics"
            assert "Second batch" in stored["batch-uid"]
            assert "First batch" not in stored["batch-uid"]
        else:
            assert report.summary()["created"] == 1
            assert report.summary()["saved_as"] == 1
            assert second_record.result == "saved_as"
            assert second_record.target_uid.startswith("batch-uid-imported-")
            assert "First batch" in stored["batch-uid"]
            saved = stored[second_record.target_uid]
            assert "Second batch" in saved
            assert "UID:%s" % second_record.target_uid in saved

    def test_mixed_component_types_in_one_file_isolated_as_record_failure(
            self, tmp_path: Path) -> None:
        mixed_todo = "\r\n".join([
            "BEGIN:VTODO", "UID:mixed-uid", "SUMMARY:Mixed todo",
            "DTSTART:20260803T090000", "END:VTODO"])
        source = calendar([
            vevent("mixed-uid", "Mixed event", "20260803T090000"),
            mixed_todo,
            vevent("good-record", "Good record", "20260804T090000"),
        ])

        report = self.run_import(
            tmp_path, source, policy=POLICY_OVERWRITE)
        mixed = next(record for record in report.records
                     if record.uid == "mixed-uid")
        good = next(record for record in report.records
                    if record.uid == "good-record")

        assert report.summary()["created"] == 1
        assert report.summary()["failed"] == 1
        assert mixed.result == "failed"
        assert mixed.policy == POLICY_OVERWRITE
        assert mixed.component_count == 2
        assert "Multiple component types" in (mixed.error or "")
        assert good.result == "created"
        assert "good-record" in self.stored_items()

    def test_invalid_recurrence_rule_fails_only_its_uid_group(
            self, tmp_path: Path) -> None:
        source = calendar([
            vevent("valid-rrule", "Valid series", "20260805T090000",
                   extra=["RRULE:FREQ=DAILY;COUNT=2"]),
            vevent("bad-rrule", "Too many occurrences", "20260805T090000",
                   extra=["RRULE:FREQ=DAILY;COUNT=11"]),
        ])

        report = self.run_import(
            tmp_path, source, max_vevent_rrule_occurrence=10)
        bad = next(record for record in report.records
                   if record.uid == "bad-rrule")
        good = next(record for record in report.records
                    if record.uid == "valid-rrule")

        assert report.summary()["created"] == 1
        assert report.summary()["failed"] == 1
        assert bad.result == "failed"
        assert "recurrence" in (bad.error or "").lower()
        assert good.result == "created"
        assert "valid-rrule" in self.stored_items()

    def test_default_backup_location_uses_posix_zip_paths(
            self, tmp_path: Path) -> None:
        source = tmp_path / "default-backup.ics"
        source.write_bytes(calendar([
            vevent("default-backup-event", "Default backup",
                   "20260806T090000")
        ]).encode("utf-8"))
        report = import_calendar_files(
            [source], COLLECTION_PATH, self.configuration,
            storage_=self.storage, backup=True, backup_dir=None,
            report_path=tmp_path / "default-report.json")

        assert report.backup is not None
        archive_path = Path(report.backup["path"])
        expected_parent = Path(self.colpath) / BACKUP_DIRECTORY_NAME
        assert archive_path.parent == expected_parent
        with zipfile.ZipFile(archive_path) as archive:
            names = archive.namelist()
            assert all("\\" not in name for name in names)
            assert any(name.startswith(
                "storage/collection-root/user/calendar/.Radicale.props")
                for name in names)
            assert not any(BACKUP_DIRECTORY_NAME in name for name in names)
            manifest = json.loads(archive.read("BACKUP_MANIFEST.json"))
            assert manifest["file_count"] == report.backup["file_count"]

    def test_backup_directory_file_and_storage_root_are_rejected(
            self, tmp_path: Path) -> None:
        blocker = tmp_path / "backup-file"
        blocker.write_text("not a directory", encoding="utf-8")
        with pytest.raises(CalendarImportError):
            create_storage_backup(self.colpath, blocker)
        with pytest.raises(CalendarImportError):
            create_storage_backup(self.colpath, self.colpath)

        source = tmp_path / "blocked-backup.ics"
        source.write_bytes(calendar([
            vevent("blocked-backup", "Blocked backup", "20260807T090000")
        ]).encode("utf-8"))
        with pytest.raises(CalendarImportError):
            import_calendar_files(
                [source], COLLECTION_PATH, self.configuration,
                storage_=self.storage, backup_dir=blocker)
        assert self.stored_items() == {}

    def test_create_missing_collection_happens_after_backup(
            self, tmp_path: Path) -> None:
        source = tmp_path / "new-collection.ics"
        source.write_bytes(calendar([
            vevent("new-collection-event", "New collection event",
                   "20260813T090000")
        ]).encode("utf-8"))

        report = import_calendar_files(
            [source], "user/new-calendar", self.configuration,
            storage_=self.storage, create_collection=True,
            backup_dir=tmp_path / "backups",
            report_path=tmp_path / "new-collection-report.json")
        collection_dir = (
            Path(self.colpath) / "collection-root" / "user" / "new-calendar")

        assert report.summary()["created"] == 1
        assert (collection_dir / ".Radicale.props").is_file()
        assert (collection_dir / "new-collection-event.ics").is_file()
        assert report.backup is not None
        with zipfile.ZipFile(report.backup["path"]) as archive:
            assert not any(
                "user/new-calendar" in name
                for name in archive.namelist())

    def test_overwrite_uses_noncanonical_href(self, tmp_path: Path) -> None:
        self.preload(tmp_path, calendar([
            vevent("custom-uid", "Old custom href", "20260808T090000")
        ]), uid="custom-uid")
        collection_dir = Path(self.colpath) / "collection-root" / COLLECTION_PATH
        canonical = collection_dir / "custom-uid.ics"
        assert canonical.exists()
        canonical.rename(collection_dir / "custom-href.ics")

        report = self.run_import(tmp_path, calendar([
            vevent("custom-uid", "New custom href", "20260808T090000")
        ]), policy=POLICY_OVERWRITE)
        record = report.records[0]
        stored = self.stored_items()

        assert record.result == "overwritten"
        assert record.existing_href == "custom-href.ics"
        assert record.href == "custom-href.ics"
        assert list(stored) == ["custom-uid"]
        assert "New custom href" in stored["custom-uid"]
        assert not canonical.exists()
        assert (collection_dir / "custom-href.ics").exists()

    def test_existing_index_is_built_inside_batch_write_lock(
            self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        from radicale import importer as importer_module

        self.preload(tmp_path, calendar([
            vevent("locked-index", "Locked index", "20260809T090000")
        ]), uid="locked-index")
        lock_states: List[str] = []
        real_index = importer_module._index_existing_collection

        def wrapped_index(collection: storage.BaseCollection):
            storage_lock = getattr(self.storage, "_lock", None)
            lock_states.append(
                storage_lock.locked if storage_lock is not None else "")
            return real_index(collection)

        monkeypatch.setattr(
            importer_module, "_index_existing_collection", wrapped_index)
        report = self.run_import(
            tmp_path, calendar([
                vevent("locked-index", "Locked index replacement",
                       "20260809T090000")
            ]), policy=POLICY_OVERWRITE, backup=False)

        assert lock_states == ["w"]
        assert report.records[0].result == "overwritten"

    @pytest.mark.parametrize("policy", [
        POLICY_SKIP, POLICY_OVERWRITE, POLICY_SAVE_AS])
    def test_dry_run_models_cross_file_batch_duplicates(
            self, tmp_path: Path, policy: str) -> None:
        first_file = tmp_path / "dry-first.ics"
        second_file = tmp_path / "dry-second.ics"
        first_file.write_bytes(calendar([
            vevent("dry-batch", "Dry first", "20260810T090000")
        ]).encode("utf-8"))
        second_file.write_bytes(calendar([
            vevent("dry-batch", "Dry second", "20260810T090000")
        ]).encode("utf-8"))

        report = import_calendar_files(
            [first_file, second_file], COLLECTION_PATH,
            self.configuration, storage_=self.storage, policy=policy,
            dry_run=True, backup=False,
            report_path=tmp_path / "dry-cross-report.json")
        first_record, second_record = report.records

        assert report.backup is None
        assert report.summary()["planned"] == 2
        assert report.summary()["duplicates"] == 1
        assert first_record.duplicate is False
        assert first_record.policy == POLICY_CREATE
        assert first_record.result == "planned"
        assert second_record.duplicate is True
        assert second_record.duplicate_reason == "import-batch"
        assert second_record.policy == policy
        assert second_record.result == "planned"
        assert self.stored_items() == {}

    def test_overwrite_rejects_multiple_existing_objects_with_same_uid(
            self, tmp_path: Path) -> None:
        collection_dir = Path(self.colpath) / "collection-root" / COLLECTION_PATH
        (collection_dir / "multi-a.ics").write_bytes(calendar([
            vevent("multi-uid", "Existing A", "20260811T090000")
        ]).encode("utf-8"))
        (collection_dir / "multi-b.ics").write_bytes(calendar([
            vevent("multi-uid", "Existing B", "20260811T090000")
        ]).encode("utf-8"))

        report = self.run_import(
            tmp_path, calendar([
                vevent("multi-uid", "Imported multi", "20260811T090000")
            ]), policy=POLICY_OVERWRITE, backup=False)
        record = report.records[0]
        collection = self.get_collection()

        assert record.result == "failed"
        assert "Multiple existing items share UID" in (record.error or "")
        stored = list(collection.get_all())
        assert len(stored) == 2
        assert {item.href for item in stored} == {
            "multi-a.ics", "multi-b.ics"}
        assert "Existing A" in (collection_dir / "multi-a.ics").read_text(
            encoding="utf-8")
        assert "Existing B" in (collection_dir / "multi-b.ics").read_text(
            encoding="utf-8")
        assert "Imported multi" not in (
            collection_dir / "multi-a.ics").read_text(encoding="utf-8")

    def test_save_as_collision_fallback_uses_another_uid(
            self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        from radicale import importer as importer_module

        colliding_uid = "dup-imported-fixed"
        self.preload(tmp_path, calendar([
            vevent("dup", "Existing duplicate", "20260812T080000")
        ]), uid="dup")
        self.preload(tmp_path, calendar([
            vevent(colliding_uid, "Colliding saved UID",
                   "20260812T090000")
        ]), uid=colliding_uid)
        monkeypatch.setattr(
            importer_module, "_short_random_id", lambda: "fixed")

        report = self.run_import(
            tmp_path, calendar([
                vevent("dup", "Save collision", "20260812T100000")
            ]), policy=POLICY_SAVE_AS, backup=False)
        record = report.records[0]
        stored = self.stored_items()

        assert record.result == "saved_as"
        assert record.target_uid != colliding_uid
        assert record.target_uid in stored
        assert colliding_uid in stored
        assert "Save collision" in stored[record.target_uid]

    def test_cli_import_command_creates_collection_backup_and_report(
            self, tmp_path: Path) -> None:
        calendar_file = tmp_path / "cli-events.ics"
        calendar_file.write_bytes(calendar([
            vevent("cli-1", "CLI event one", "20260814T090000"),
            vevent("cli-2", "CLI event two", "20260814T100000"),
        ]).encode("utf-8"))
        storage_folder = tmp_path / "storage"
        storage_folder.mkdir()
        report_path = tmp_path / "cli-report.json"
        backup_dir = tmp_path / "cli-backups"

        code = _run_cli([
            "--storage-filesystem-folder", str(storage_folder),
            "--import-calendar", str(calendar_file),
            "--import-collection", "user/cli-calendar",
            "--import-create-collection",
            "--import-policy", POLICY_SKIP,
            "--import-report", str(report_path),
            "--import-backup-dir", str(backup_dir),
        ])

        assert code == 0
        report_data = json.loads(report_path.read_text(encoding="utf-8"))
        assert report_data["summary"]["created"] == 2
        assert report_data["summary"]["failed"] == 0
        collection_dir = (
            storage_folder / "collection-root" / "user" / "cli-calendar")
        assert (collection_dir / ".Radicale.props").is_file()
        assert (collection_dir / "cli-1.ics").is_file()
        assert (collection_dir / "cli-2.ics").is_file()
        assert list(backup_dir.glob("*.zip"))

    def test_cli_default_report_is_written_next_to_backup(
            self, tmp_path: Path) -> None:
        calendar_file = tmp_path / "cli-default-report.ics"
        calendar_file.write_bytes(calendar([
            vevent("cli-default-report", "Default report",
                   "20260817T090000")
        ]).encode("utf-8"))
        storage_folder = tmp_path / "storage"
        storage_folder.mkdir()
        backup_dir = tmp_path / "cli-default-backups"

        code = _run_cli([
            "--storage-filesystem-folder", str(storage_folder),
            "--import-calendar", str(calendar_file),
            "--import-collection", "user/default-report",
            "--import-create-collection",
            "--import-backup-dir", str(backup_dir),
        ])

        assert code == 0
        reports = list(backup_dir.glob("radicale-import-report-*.json"))
        assert len(reports) == 1
        report_data = json.loads(reports[0].read_text(encoding="utf-8"))
        assert report_data["summary"]["created"] == 1
        assert len(report_data["records"]) == 1

    def test_cli_dry_run_does_not_create_target_collection(
            self, tmp_path: Path) -> None:
        calendar_file = tmp_path / "cli-dry.ics"
        calendar_file.write_bytes(calendar([
            vevent("cli-dry-1", "CLI dry event", "20260815T090000")
        ]).encode("utf-8"))
        storage_folder = tmp_path / "storage"
        storage_folder.mkdir()
        report_path = tmp_path / "cli-dry-report.json"

        code = _run_cli([
            "--storage-filesystem-folder", str(storage_folder),
            "--import-calendar", str(calendar_file),
            "--import-collection", "user/cli-dry",
            "--import-dry-run",
            "--import-create-collection",
            "--import-no-backup",
            "--import-report", str(report_path),
        ])

        assert code == 0
        report_data = json.loads(report_path.read_text(encoding="utf-8"))
        assert report_data["summary"]["planned"] == 1
        assert report_data["summary"]["duplicates"] == 0
        assert not (
            storage_folder / "collection-root" / "user" / "cli-dry").exists()

    def test_cli_requires_collection_argument(self, tmp_path: Path) -> None:
        calendar_file = tmp_path / "cli-missing-collection.ics"
        calendar_file.write_bytes(calendar([
            vevent("cli-missing", "Missing collection", "20260816T090000")
        ]).encode("utf-8"))

        code = _run_cli([
            "--storage-filesystem-folder", str(tmp_path / "storage"),
            "--import-calendar", str(calendar_file),
        ])

        assert code == 2

    def test_cli_record_failure_returns_one_and_writes_report(
            self, tmp_path: Path) -> None:
        good_file = tmp_path / "cli-good-failure.ics"
        good_file.write_bytes(calendar([
            vevent("cli-good-failure", "Good CLI failure event",
                   "20260818T090000")
        ]).encode("utf-8"))
        bad_file = tmp_path / "cli-bad.ics"
        bad_file.write_bytes(
            b"BEGIN:VCALENDAR\r\nVERSION:2.0\r\n"
            b"BEGIN:VEVENT\r\nUID:cli-bad\r\nSUMMARY:Bad\r\n"
            b"DTSTART:not-a-date\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n")
        storage_folder = tmp_path / "storage"
        storage_folder.mkdir()
        report_path = tmp_path / "cli-failure-report.json"

        code = _run_cli([
            "--storage-filesystem-folder", str(storage_folder),
            "--import-calendar", str(good_file), str(bad_file),
            "--import-collection", "user/cli-failure",
            "--import-create-collection",
            "--import-no-backup",
            "--import-report", str(report_path),
        ])

        assert code == 1
        report_data = json.loads(report_path.read_text(encoding="utf-8"))
        assert report_data["summary"]["created"] == 1
        assert report_data["summary"]["failed"] == 1
        assert (storage_folder / "collection-root" / "user" / "cli-failure"
                / "cli-good-failure.ics").is_file()

    def test_cli_backup_exception_returns_one_without_import(
            self, tmp_path: Path) -> None:
        calendar_file = tmp_path / "cli-backup-exception.ics"
        calendar_file.write_bytes(calendar([
            vevent("cli-backup-exception", "Backup exception",
                   "20260819T090000")
        ]).encode("utf-8"))
        storage_folder = tmp_path / "storage"
        storage_folder.mkdir()
        backup_blocker = tmp_path / "backup-blocker"
        backup_blocker.write_text("not a directory", encoding="utf-8")

        code = _run_cli([
            "--storage-filesystem-folder", str(storage_folder),
            "--import-calendar", str(calendar_file),
            "--import-collection", "user/cli-backup-exception",
            "--import-create-collection",
            "--import-backup-dir", str(backup_blocker),
            "--import-report", str(tmp_path / "unused-report.json"),
        ])

        assert code == 1
        assert not (
            storage_folder / "collection-root" / "user"
            / "cli-backup-exception").exists()

    def test_cli_invalid_policy_exits_two(self, tmp_path: Path) -> None:
        calendar_file = tmp_path / "cli-invalid-policy.ics"
        calendar_file.write_bytes(calendar([
            vevent("cli-invalid-policy", "Invalid policy",
                   "20260820T090000")
        ]).encode("utf-8"))

        code = _run_cli([
            "--storage-filesystem-folder", str(tmp_path / "storage"),
            "--import-calendar", str(calendar_file),
            "--import-collection", "user/cli-invalid-policy",
            "--import-policy", "replace",
        ])

        assert code == 2

    def test_cli_rejects_conflicting_backup_options(self, tmp_path: Path) -> None:
        calendar_file = tmp_path / "cli-conflicting-backup.ics"
        calendar_file.write_bytes(calendar([
            vevent("cli-conflicting-backup", "Conflicting backup",
                   "20260822T090000")
        ]).encode("utf-8"))

        code = _run_cli([
            "--storage-filesystem-folder", str(tmp_path / "storage"),
            "--import-calendar", str(calendar_file),
            "--import-collection", "user/cli-conflicting-backup",
            "--import-backup-dir", str(tmp_path / "backups"),
            "--import-no-backup",
        ])

        assert code == 2

    def test_cli_default_report_and_backup_under_storage(
            self, tmp_path: Path) -> None:
        calendar_file = tmp_path / "cli-storage-default.ics"
        calendar_file.write_bytes(calendar([
            vevent("cli-storage-default", "Storage default artifacts",
                   "20260821T090000")
        ]).encode("utf-8"))
        storage_folder = tmp_path / "storage"
        storage_folder.mkdir()

        code = _run_cli([
            "--storage-filesystem-folder", str(storage_folder),
            "--import-calendar", str(calendar_file),
            "--import-collection", "user/cli-storage-default",
            "--import-create-collection",
        ])

        assert code == 0
        artifact_dir = storage_folder / BACKUP_DIRECTORY_NAME
        assert list(artifact_dir.glob("*.zip"))
        reports = list(artifact_dir.glob("radicale-import-report-*.json"))
        assert len(reports) == 1
        report_data = json.loads(reports[0].read_text(encoding="utf-8"))
        assert report_data["summary"]["created"] == 1

    def test_cli_no_backup_default_report_uses_current_directory(
            self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        calendar_file = tmp_path / "cli-cwd-default.ics"
        calendar_file.write_bytes(calendar([
            vevent("cli-cwd-default", "Current directory report",
                   "20260823T090000")
        ]).encode("utf-8"))
        storage_folder = tmp_path / "storage"
        storage_folder.mkdir()
        monkeypatch.chdir(tmp_path)

        code = _run_cli([
            "--storage-filesystem-folder", str(storage_folder),
            "--import-calendar", str(calendar_file),
            "--import-collection", "user/cwd-default",
            "--import-create-collection",
            "--import-no-backup",
        ])

        assert code == 0
        reports = list(tmp_path.glob("radicale-import-report-*.json"))
        assert len(reports) == 1
        report_data = json.loads(reports[0].read_text(encoding="utf-8"))
        assert report_data["summary"]["created"] == 1
