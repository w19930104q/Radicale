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

"""Safe bulk import of iCalendar files into a Radicale collection.

Each calendar file is split into UID groups. A UID group is stored as one
Radicale item, so a recurring master and its RECURRENCE-ID overrides remain
in the same calendar object. The same UID appearing in a later source record
within one run is treated as an in-batch duplicate and receives the selected
skip, overwrite, or save-as policy.

Duplicate handling is explicit.  ``skip`` leaves an existing UID untouched,
``overwrite`` replaces the matching stored item, and ``save_as`` stores the
incoming group under a fresh UID and href.  A complete ZIP backup of the
storage folder is created before any write.

The default ``multifilesystem`` backend coordinates separate CLI and server
processes with ``.Radicale.lock``.  ``multifilesystem_nolock`` uses only a
process-local lock, so a separate import process is not mutually excluded
from a live server using that backend.
"""

import contextlib
import copy
import json
import os
import time
import zipfile
from collections import OrderedDict, defaultdict
from dataclasses import asdict, dataclass, field
from datetime import date, datetime, timezone
from hashlib import sha256
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple, Union

import vobject

from radicale import config as radicale_config
from radicale import item as radicale_item
from radicale import pathutils, storage
from radicale.log import logger

SCHEMA_VERSION = 1

POLICY_SKIP = "skip"
POLICY_OVERWRITE = "overwrite"
POLICY_SAVE_AS = "save_as"
POLICIES: Sequence[str] = (
    POLICY_SKIP, POLICY_OVERWRITE, POLICY_SAVE_AS)

POLICY_CREATE = "create"

RESULT_CREATED = "created"
RESULT_SKIPPED = "skipped"
RESULT_OVERWRITTEN = "overwritten"
RESULT_SAVED_AS = "saved_as"
RESULT_FAILED = "failed"
RESULT_PLANNED = "planned"

BACKUP_DIRECTORY_NAME = ".Radicale-import-backups"
IMPORT_PRODID = u"-//Radicale//NONSGML Calendar Import//EN"
CALENDAR_COMPONENT_KINDS = ("vevent", "vtodo", "vjournal")

PathLike = Union[str, os.PathLike]


class CalendarImportError(Exception):
    """The calendar import cannot be started or completed safely."""


@dataclass
class BackupInfo:
    """Information about the complete pre-import storage backup."""

    path: str
    sha256: str
    file_count: int
    total_bytes: int
    verified: bool
    created_at: str
    excluded_paths: List[str] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class ImportRecord:
    """One imported UID group and its verifiable outcome."""

    index: int
    source_file: str
    source_record: int
    uid: str
    target_uid: str
    summary: Optional[str]
    start: Optional[str]
    end: Optional[str]
    component_count: int
    recurrence_ids: List[str] = field(default_factory=list)
    duplicate: bool = False
    duplicate_reason: Optional[str] = None
    existing_href: Optional[str] = None
    existing_etag: Optional[str] = None
    policy: str = POLICY_SKIP
    result: str = RESULT_PLANNED
    href: Optional[str] = None
    etag: Optional[str] = None
    sha256: Optional[str] = None
    warnings: List[str] = field(default_factory=list)
    error: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class ImportReport:
    """The complete result of one import run."""

    job_id: str
    started_at: str
    collection_path: str
    policy: str
    dry_run: bool
    source_files: List[str]
    records: List[ImportRecord] = field(default_factory=list)
    backup: Optional[Dict[str, Any]] = None
    report_path: Optional[str] = None
    finished_at: Optional[str] = None
    duration_seconds: Optional[float] = None

    def summary(self) -> Dict[str, int]:
        counts = {
            RESULT_CREATED: 0,
            RESULT_SKIPPED: 0,
            RESULT_OVERWRITTEN: 0,
            RESULT_SAVED_AS: 0,
            RESULT_FAILED: 0,
            RESULT_PLANNED: 0,
        }
        duplicates = 0
        for record in self.records:
            counts[record.result] = counts.get(record.result, 0) + 1
            duplicates += int(record.duplicate)
        counts["total"] = len(self.records)
        counts["duplicates"] = duplicates
        return counts

    def to_dict(self) -> Dict[str, Any]:
        data = asdict(self)
        data["schema_version"] = SCHEMA_VERSION
        data["summary"] = self.summary()
        return data

    def write_json(self, path: PathLike) -> str:
        report_path = Path(path)
        report_path.parent.mkdir(parents=True, exist_ok=True)
        payload = json.dumps(self.to_dict(), ensure_ascii=False, indent=2)
        temporary = report_path.with_name(
            "%s.tmp-%s" % (report_path.name, _short_random_id()))
        try:
            temporary.write_text(payload, encoding="utf-8")
            os.replace(temporary, report_path)
        finally:
            with contextlib.suppress(OSError):
                temporary.unlink()
        return str(report_path)


def new_report_path(directory: PathLike) -> str:
    """Return a unique timestamped JSON report path in ``directory``."""

    report_directory = Path(os.fspath(directory))
    return str(report_directory / (
        "radicale-import-report-%s-%s.json" %
        (_timestamp(), _short_random_id())))


@dataclass
class _ParsedRecord:
    record: ImportRecord
    item: Optional[radicale_item.Item]


@dataclass
class _ExistingEntry:
    href: str
    uid: str
    etag: str


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _timestamp() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def _short_random_id() -> str:
    return os.urandom(8).hex()


def _sha256_file(path: Path) -> str:
    digest = sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _sha256_text(text: str) -> str:
    return sha256(text.encode("utf-8")).hexdigest()


def normalize_policy(policy: str) -> str:
    if policy not in POLICIES:
        raise CalendarImportError(
            "Unsupported duplicate policy %r; expected one of %s" %
            (policy, ", ".join(POLICIES)))
    return policy


def normalize_collection_path(collection_path: PathLike) -> str:
    try:
        sanitized = pathutils.sanitize_path(os.fspath(collection_path))
        normalized = pathutils.strip_path(sanitized)
    except (ValueError, TypeError) as exc:
        raise CalendarImportError(
            "Invalid collection path %r: %s" % (collection_path, exc)
        ) from exc
    if not normalized:
        raise CalendarImportError("A target collection path is required")
    return normalized


def expand_calendar_paths(paths: Iterable[PathLike]) -> List[Path]:
    """Expand directories and return deterministic calendar file paths."""

    result: List[Path] = []
    for raw_path in paths:
        path = Path(os.fspath(raw_path))
        if path.is_dir():
            for child in sorted(path.iterdir(), key=lambda item: item.name):
                if (child.is_file() and
                        child.suffix.lower() in (".ics", ".ifb")):
                    result.append(child)
        else:
            result.append(path)
    return result


def create_storage_backup(storage_folder: PathLike,
                          backup_dir: Optional[PathLike] = None
                          ) -> BackupInfo:
    """Create and verify a ZIP backup of the complete storage folder."""

    source = Path(os.fspath(storage_folder))
    if not source.is_dir():
        raise CalendarImportError(
            "Storage folder %r does not exist or is not a directory" % source)
    source_resolved = source.resolve()

    if backup_dir is None:
        backup_root = source / BACKUP_DIRECTORY_NAME
    else:
        backup_root = Path(os.fspath(backup_dir))
    try:
        backup_root_resolved = backup_root.resolve()
    except OSError as exc:
        raise CalendarImportError(
            "Cannot resolve backup directory %r: %s" %
            (backup_root, exc)) from exc
    if backup_root_resolved == source_resolved:
        raise CalendarImportError(
            "Backup directory %r must not be the storage folder itself" %
            backup_root)
    try:
        backup_root.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        raise CalendarImportError(
            "Cannot create backup directory %r: %s" %
            (backup_root, exc)) from exc
    archive_path = backup_root / (
        "radicale-storage-%s-%s.zip" % (_timestamp(), _short_random_id()))

    manifest_files: List[Dict[str, Any]] = []
    total_bytes = 0
    excluded_paths: List[str] = []
    if _is_same_or_inside(backup_root, source):
        try:
            excluded_paths.append(
                backup_root.resolve().relative_to(source_resolved).as_posix())
        except ValueError:
            pass
    try:
        with zipfile.ZipFile(
                archive_path, "w", compression=zipfile.ZIP_DEFLATED,
                compresslevel=6) as archive:
            for root, directory_names, file_names in os.walk(source):
                root_path = Path(root)
                directory_names[:] = sorted(
                    name for name in directory_names
                    if not _is_same_or_inside(
                        root_path / name, backup_root))
                for file_name in sorted(file_names):
                    file_path = root_path / file_name
                    if not file_path.is_file():
                        continue
                    if _is_same_or_inside(file_path, backup_root):
                        continue
                    try:
                        relative_path = file_path.relative_to(source)
                    except ValueError:
                        continue
                    file_size = file_path.stat().st_size
                    file_hash = _sha256_file(file_path)
                    manifest_files.append({
                        "path": relative_path.as_posix(),
                        "size": file_size,
                        "sha256": file_hash,
                    })
                    archive.write(
                        file_path,
                        arcname="storage/" + relative_path.as_posix())
                    total_bytes += file_size

            manifest = {
                "schema_version": SCHEMA_VERSION,
                "created_at": _now_iso(),
                "storage_folder": str(source),
                "file_count": len(manifest_files),
                "total_bytes": total_bytes,
                "files": manifest_files,
            }
            archive.writestr(
                "BACKUP_MANIFEST.json",
                json.dumps(manifest, ensure_ascii=False, indent=2).encode(
                    "utf-8"))

        _verify_backup_archive(archive_path, manifest_files)
    except CalendarImportError:
        with contextlib.suppress(OSError):
            archive_path.unlink()
        raise
    except (OSError, zipfile.BadZipFile, ValueError) as exc:
        with contextlib.suppress(OSError):
            archive_path.unlink()
        raise CalendarImportError(
            "Could not create complete backup %r: %s" %
            (archive_path, exc)) from exc

    return BackupInfo(
        path=str(archive_path),
        sha256=_sha256_file(archive_path),
        file_count=len(manifest_files),
        total_bytes=total_bytes,
        verified=True,
        created_at=_now_iso(),
        excluded_paths=excluded_paths)


def _verify_backup_archive(archive_path: Path,
                           manifest_files: Sequence[Dict[str, Any]]) -> None:
    """Verify ZIP CRCs and the SHA-256 manifest entries after writing."""

    with zipfile.ZipFile(archive_path, "r") as archive:
        damaged_member = archive.testzip()
        if damaged_member is not None:
            raise CalendarImportError(
                "Backup archive verification failed at %r" % damaged_member)
        try:
            manifest = json.loads(
                archive.read("BACKUP_MANIFEST.json").decode("utf-8"))
        except (KeyError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise CalendarImportError(
                "Backup manifest in %r is invalid: %s" %
                (archive_path, exc)) from exc
        if manifest.get("file_count") != len(manifest_files):
            raise CalendarImportError("Backup manifest file count mismatch")
        archived_names = set(archive.namelist())
        for entry in manifest_files:
            member_name = "storage/" + entry["path"]
            if member_name not in archived_names:
                raise CalendarImportError(
                    "Backup archive is missing %r" % member_name)
            content = archive.read(member_name)
            if (len(content) != entry["size"] or
                    _sha256_text_bytes(content) != entry["sha256"]):
                raise CalendarImportError(
                    "Backup content verification failed for %r" % member_name)


def _sha256_text_bytes(content: bytes) -> str:
    return sha256(content).hexdigest()


def _is_same_or_inside(path: Path, directory: Path) -> bool:
    try:
        path.resolve().relative_to(directory.resolve())
    except ValueError:
        return False
    return True


def _property_value(component: vobject.base.Component,
                    property_name: str) -> Optional[str]:
    property_object = getattr(component, property_name, None)
    if property_object is None:
        return None
    value = getattr(property_object, "value", property_object)
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    return str(value)


def _component_fingerprint(component: vobject.base.Component) -> str:
    digest = sha256()
    for property_name in sorted(component.contents):
        for content_line in component.contents[property_name]:
            digest.update(content_line.serialize().encode("utf-8"))
    return digest.hexdigest()


def _primary_component(
        components: Sequence[vobject.base.Component]
        ) -> vobject.base.Component:
    for component in components:
        if not hasattr(component, "recurrence_id"):
            return component
    return components[0]


def _ensure_calendar_uids(calendar: vobject.base.Component) -> None:
    """Add UIDs before splitting a calendar into Radicale items."""

    used_uids = {
        radicale_item.get_uid(component)
        for kind in CALENDAR_COMPONENT_KINDS
        for component in getattr(calendar, "%s_list" % kind, [])
        if radicale_item.get_uid(component)}
    for kind in CALENDAR_COMPONENT_KINDS:
        for component in getattr(calendar, "%s_list" % kind, []):
            if radicale_item.get_uid(component):
                continue
            uid = radicale_item.find_available_uid(used_uids.__contains__)
            used_uids.add(uid)
            if hasattr(component, "uid"):
                component.uid.value = uid
            else:
                component.add("UID").value = uid


def parse_calendar_file(
        file_path: PathLike, collection_path: str,
        encoding: str = "utf-8",
        max_vevent_rrule_occurrence: int = 10000
        ) -> List[_ParsedRecord]:
    """Parse one calendar file into validated UID-grouped import records."""

    source_path = Path(os.fspath(file_path))
    try:
        text = source_path.read_bytes().decode(encoding)
    except (OSError, UnicodeDecodeError) as exc:
        raise CalendarImportError(
            "Cannot read calendar file %r with encoding %r: %s" %
            (source_path, encoding, exc)) from exc

    try:
        top_components = radicale_item.read_components(text)
    except Exception as exc:
        raise CalendarImportError(
            "Cannot parse iCalendar file %r: %s" % (source_path, exc)
        ) from exc
    if not top_components:
        raise CalendarImportError(
            "Calendar file %r contains no iCalendar component" % source_path)

    parsed_records: List[_ParsedRecord] = []
    source_record_number = 0
    for top_component in top_components:
        if top_component.name == "VCALENDAR":
            calendar = top_component
        elif top_component.name in CALENDAR_COMPONENT_KINDS:
            calendar = vobject.iCalendar()
            calendar.add(top_component)
        else:
            raise CalendarImportError(
                "Unsupported iCalendar root component %r in %r" %
                (top_component.name, source_path))

        _ensure_calendar_uids(calendar)

        groups: "OrderedDict[str, List[vobject.base.Component]]" = \
            OrderedDict()
        for kind in CALENDAR_COMPONENT_KINDS:
            for component in getattr(calendar, "%s_list" % kind, []):
                uid = radicale_item.get_uid(component)
                if not uid:
                    raise CalendarImportError(
                        "Calendar component in %r has no UID" % source_path)
                groups.setdefault(uid, []).append(component)

        for uid, components in groups.items():
            source_record_number += 1
            unique_components: List[vobject.base.Component] = []
            seen_fingerprints = set()
            duplicate_components = 0
            for component in components:
                fingerprint = _component_fingerprint(component)
                if fingerprint in seen_fingerprints:
                    duplicate_components += 1
                    continue
                seen_fingerprints.add(fingerprint)
                unique_components.append(component)

            primary = _primary_component(unique_components)
            recurrence_ids = [
                value for component in unique_components
                if (value := _property_value(component, "recurrence_id"))
                is not None
            ]
            record = ImportRecord(
                index=-1,
                source_file=str(source_path),
                source_record=source_record_number,
                uid=uid,
                target_uid=uid,
                summary=_property_value(primary, "summary"),
                start=_property_value(primary, "dtstart"),
                end=_property_value(primary, "dtend"),
                component_count=len(unique_components),
                recurrence_ids=recurrence_ids,
                policy=POLICY_SKIP,
                result=RESULT_PLANNED)
            if duplicate_components:
                record.warnings.append(
                    "Removed %d exact duplicate component(s) from the "
                    "import group" % duplicate_components)

            try:
                import_calendar = vobject.iCalendar()
                for timezone_component in calendar.components():
                    if timezone_component.name == "VTIMEZONE":
                        import_calendar.add(
                            copy.deepcopy(timezone_component))
                for component in unique_components:
                    import_calendar.add(component)
                import_calendar.add(vobject.base.ContentLine(
                    "PRODID", [], IMPORT_PRODID))
                radicale_item.check_and_sanitize_items(
                    [import_calendar], max_vevent_rrule_occurrence,
                    is_collection=False, tag="VCALENDAR")
                item = radicale_item.Item(
                    collection_path=collection_path,
                    vobject_item=import_calendar)
                item.prepare()
            except Exception as exc:
                record.result = RESULT_FAILED
                record.error = "%s: %s" % (type(exc).__name__, exc)
                parsed_records.append(_ParsedRecord(record, None))
                continue

            record.sha256 = _sha256_text(item.serialize())
            parsed_records.append(_ParsedRecord(record, item))

    return parsed_records


def _find_existing_collection(
        storage_: storage.BaseStorage, collection_path: str,
        ) -> Optional[storage.BaseCollection]:
    storage_path = "/" + collection_path
    discovered = list(storage_.discover(storage_path, "0"))
    collections = [
        candidate for candidate in discovered
        if isinstance(candidate, storage.BaseCollection)]
    if collections:
        collection = collections[0]
        if collection.tag != "VCALENDAR":
            raise CalendarImportError(
                "Collection %r has tag %r; calendar import requires "
                "VCALENDAR" % (collection_path, collection.tag))
        return collection
    if any(isinstance(candidate, radicale_item.Item)
           for candidate in discovered):
        raise CalendarImportError(
            "Path %r is an item, not a calendar collection" %
            collection_path)
    return None


def _ensure_collection_for_write(
        storage_: storage.BaseStorage, collection_path: str
        ) -> storage.BaseCollection:
    """Create the target collection; caller must hold the write lock."""

    existing = _find_existing_collection(storage_, collection_path)
    if existing is not None:
        return existing
    storage_path = "/" + collection_path
    collection, _, _ = storage_.create_collection(
        storage_path, props={"tag": "VCALENDAR"})
    return collection


def _index_existing_collection(
        collection: storage.BaseCollection
        ) -> Tuple[Dict[str, List[_ExistingEntry]], set]:
    index: Dict[str, List[_ExistingEntry]] = defaultdict(list)
    used_hrefs = set()
    for item in collection.get_all():
        href = item.href or ""
        if href:
            used_hrefs.add(href)
        index[item.uid].append(_ExistingEntry(
            href=href, uid=item.uid, etag=item.etag))
    return index, used_hrefs


def _default_href_candidates(uid: str) -> List[str]:
    candidates: List[str] = []
    if pathutils.is_safe_filesystem_path_component(uid):
        candidates.append(
            uid if uid.lower().endswith(".ics") else uid + ".ics")
    candidates.append(radicale_item.get_etag(uid).strip('"') + ".ics")
    return candidates


def _free_collection_href(
        collection: storage.BaseCollection, uid: str,
        used_hrefs: set) -> str:
    filesystem_path = getattr(collection, "_filesystem_path", None)

    def available(href: str) -> bool:
        if href in used_hrefs:
            return False
        if filesystem_path and os.path.lexists(
                os.path.join(filesystem_path, href)):
            return False
        if filesystem_path and hasattr(os, "pathconf"):
            with contextlib.suppress(OSError, ValueError):
                name_max = os.pathconf(filesystem_path, "PC_NAME_MAX")
                if len(href.encode("utf-8")) > name_max:
                    return False
        return True

    for candidate in _default_href_candidates(uid):
        if available(candidate):
            return candidate
    return radicale_item.find_available_uid(available, suffix=".ics")


def _select_existing_match(matches: Sequence[_ExistingEntry],
                           uid: str) -> _ExistingEntry:
    preferred = _default_href_candidates(uid)[0]
    return sorted(
        matches,
        key=lambda entry: (entry.href != preferred, entry.href))[0]


def _unique_uid(original_uid: str, used_uids: Iterable[str]) -> str:
    used = set(used_uids)
    candidate = "%s-imported-%s" % (original_uid, _short_random_id())
    if candidate not in used:
        return candidate
    return radicale_item.find_available_uid(used.__contains__)


def _retarget_item(item: radicale_item.Item, new_uid: str,
                   collection_path: str) -> radicale_item.Item:
    calendar = item.vobject_item
    for kind in CALENDAR_COMPONENT_KINDS:
        for component in getattr(calendar, "%s_list" % kind, []):
            if hasattr(component, "uid"):
                component.uid.value = new_uid
            else:
                component.add("UID").value = new_uid
    retargeted = radicale_item.Item(
        collection_path=collection_path, vobject_item=calendar)
    retargeted.prepare()
    return retargeted


def import_calendar_files(
        file_paths: Iterable[PathLike], collection_path: PathLike,
        configuration: Optional[radicale_config.Configuration] = None,
        *, policy: str = POLICY_SKIP, backup: bool = True,
        backup_dir: Optional[PathLike] = None,
        report_path: Optional[PathLike] = None,
        dry_run: bool = False, create_collection: bool = False,
        storage_: Optional[storage.BaseStorage] = None,
        encoding: Optional[str] = None,
        max_vevent_rrule_occurrence: Optional[int] = None
        ) -> ImportReport:
    """Import calendar files into ``collection_path``.

    See :class:`ImportReport` for the per-record result.  The function raises
    :class:`CalendarImportError` for invalid arguments or an unusable storage
    state.  Failures of individual records are reported in the result.
    """

    policy = normalize_policy(policy)
    normalized_collection = normalize_collection_path(collection_path)
    started_at = _now_iso()
    started_perf = time.perf_counter()
    job_id = _short_random_id()

    if configuration is None:
        configuration = getattr(storage_, "configuration", None)
        if configuration is None:
            configuration = radicale_config.load()
    if encoding is None:
        encoding = configuration.get("encoding", "stock")
    if max_vevent_rrule_occurrence is None:
        max_vevent_rrule_occurrence = configuration.get(
            "server", "max_vevent_rrule_occurrence")

    if storage_ is None:
        storage_ = storage.load(configuration)
    collection = _find_existing_collection(
        storage_, normalized_collection)
    if collection is None and not create_collection:
        raise CalendarImportError(
            "Calendar collection %r does not exist; create it first or "
            "use --import-create-collection" % normalized_collection)

    source_paths = expand_calendar_paths(file_paths)
    if not source_paths:
        raise CalendarImportError("No calendar files were provided")

    parsed_records: List[_ParsedRecord] = []
    for source_index, source_path in enumerate(source_paths):
        try:
            parsed_records.extend(parse_calendar_file(
                source_path, normalized_collection, encoding,
                max_vevent_rrule_occurrence))
        except CalendarImportError as exc:
            logger.error("Calendar import file %r failed: %s",
                         source_path, exc)
            record = ImportRecord(
                index=-1, source_file=str(source_path), source_record=0,
                uid="", target_uid="", summary=None, start=None, end=None,
                component_count=0, policy=policy, result=RESULT_FAILED,
                error=str(exc))
            parsed_records.append(_ParsedRecord(record, None))
        except Exception as exc:
            logger.exception("Unexpected calendar import parse failure for %r",
                             source_path)
            record = ImportRecord(
                index=-1, source_file=str(source_path), source_record=0,
                uid="", target_uid="", summary=None, start=None, end=None,
                component_count=0, policy=policy, result=RESULT_FAILED,
                error="%s: %s" % (type(exc).__name__, exc))
            parsed_records.append(_ParsedRecord(record, None))

    for index, parsed in enumerate(parsed_records):
        parsed.record.index = index
        parsed.record.policy = policy

    storage_type = configuration.get("storage", "type")
    if backup and not dry_run and storage_type not in (
            "multifilesystem", "multifilesystem_nolock"):
        raise CalendarImportError(
            "Filesystem backup is only supported by the built-in "
            "multifilesystem storage backends; create a storage-specific "
            "backup or pass backup=False")

    backup_data: Optional[Dict[str, Any]] = None
    if backup and not dry_run:
        storage_folder = configuration.get("storage", "filesystem_folder")
        with storage_.acquire_lock("r", "", request="IMPORT_BACKUP"):
            backup_info = create_storage_backup(storage_folder, backup_dir)
        backup_data = backup_info.to_dict()
        logger.info("Calendar import backup created: %s", backup_info.path)
        if backup_info.excluded_paths:
            logger.info("Backup excluded recursion/backup paths: %s",
                        ", ".join(backup_info.excluded_paths))

    report = ImportReport(
        job_id=job_id, started_at=started_at,
        collection_path=normalized_collection, policy=policy,
        dry_run=dry_run, source_files=[str(path) for path in source_paths],
        records=[parsed.record for parsed in parsed_records],
        backup=backup_data)

    def classify_record(record: ImportRecord,
                        existing_index: Dict[str, List[_ExistingEntry]],
                        batch_primary: Dict[str, _ExistingEntry]
                        ) -> Tuple[bool, Optional[_ExistingEntry]]:
        initial_matches = existing_index.get(record.uid, [])
        batch_entry = batch_primary.get(record.uid)
        is_duplicate = bool(initial_matches or batch_entry)
        record.duplicate = is_duplicate
        record.policy = policy if is_duplicate else POLICY_CREATE
        if initial_matches:
            match = _select_existing_match(initial_matches, record.uid)
            record.existing_href = match.href
            record.existing_etag = match.etag
            record.duplicate_reason = "uid"
            return True, match
        if batch_entry is not None:
            record.existing_href = batch_entry.href
            record.existing_etag = batch_entry.etag
            record.duplicate_reason = "import-batch"
            return True, batch_entry
        record.duplicate_reason = None
        return False, None

    batch_primary: Dict[str, _ExistingEntry] = {}
    if dry_run:
        planned_hrefs: set = set()
        if collection is None:
            initial_index: Dict[str, List[_ExistingEntry]] = {}
        else:
            initial_index, planned_hrefs = _index_existing_collection(
                collection)
        for parsed in parsed_records:
            record = parsed.record
            if parsed.item is None:
                continue
            classify_record(record, initial_index, batch_primary)
            record.result = RESULT_PLANNED
            if not record.duplicate:
                if collection is not None:
                    projected_href = _free_collection_href(
                        collection, record.uid, planned_hrefs)
                else:
                    projected_href = _default_href_candidates(
                        record.uid)[0]
                planned_hrefs.add(projected_href)
                record.href = projected_href
                batch_primary[record.uid] = _ExistingEntry(
                    href=projected_href,
                    uid=record.uid, etag="")
    else:
        # One batch write lock makes the fresh index, duplicate decisions and
        # all writes atomic with respect to other Radicale storage clients.
        # The storage hook therefore runs once after the complete batch.
        with storage_.acquire_lock(
                "w", "", path="/" + normalized_collection,
                request="IMPORT_BATCH"):
            # Re-resolve inside the lock so a concurrent delete/recreate or
            # tag change during planning/backup cannot use a stale handle.
            locked_collection = _find_existing_collection(
                storage_, normalized_collection)
            if locked_collection is None:
                collection = _ensure_collection_for_write(
                    storage_, normalized_collection)
            else:
                collection = locked_collection
            assert collection is not None
            initial_index, used_hrefs = _index_existing_collection(
                collection)
            used_uids = set(initial_index)
            batch_primary = {}

            for parsed in parsed_records:
                record = parsed.record
                item = parsed.item
                if item is None:
                    continue

                try:
                    is_duplicate, matched_entry = classify_record(
                        record, initial_index, batch_primary)

                    if not is_duplicate:
                        href = _free_collection_href(
                            collection, record.uid, used_hrefs)
                        uploaded, _old_item = collection.upload(href, item)
                        entry = _ExistingEntry(
                            href=uploaded.href or href, uid=record.uid,
                            etag=uploaded.etag)
                        record.href = entry.href
                        record.etag = entry.etag
                        record.sha256 = _sha256_text(item.serialize())
                        record.result = RESULT_CREATED
                        used_hrefs.add(entry.href)
                        used_uids.add(record.uid)
                        batch_primary[record.uid] = entry
                        logger.debug(
                            "Calendar import created UID %r at %r",
                            record.uid, entry.href)
                        continue

                    if policy == POLICY_SKIP:
                        record.result = RESULT_SKIPPED
                        logger.debug("Calendar import skipped duplicate UID %r",
                                     record.uid)
                        continue

                    if policy == POLICY_OVERWRITE:
                        initial_matches = initial_index.get(record.uid, [])
                        if len(initial_matches) > 1 and matched_entry in initial_matches:
                            raise CalendarImportError(
                                "Multiple existing items share UID %r; resolve "
                                "the duplicate storage objects before overwrite"
                                % record.uid)
                        assert matched_entry is not None
                        target_href = matched_entry.href
                        uploaded, _old_item = collection.upload(
                            target_href, item)
                        matched_entry.href = uploaded.href or target_href
                        matched_entry.etag = uploaded.etag
                        record.href = matched_entry.href
                        record.etag = matched_entry.etag
                        record.sha256 = _sha256_text(item.serialize())
                        record.result = RESULT_OVERWRITTEN
                        used_hrefs.add(matched_entry.href)
                        batch_primary[record.uid] = matched_entry
                        logger.debug(
                            "Calendar import overwrote duplicate UID %r at %r",
                            record.uid, matched_entry.href)
                        continue

                    if policy == POLICY_SAVE_AS:
                        new_uid = _unique_uid(record.uid, used_uids)
                        saved_item = _retarget_item(
                            item, new_uid, normalized_collection)
                        href = _free_collection_href(
                            collection, new_uid, used_hrefs)
                        uploaded, _old_item = collection.upload(
                            href, saved_item)
                        entry = _ExistingEntry(
                            href=uploaded.href or href, uid=new_uid,
                            etag=uploaded.etag)
                        record.target_uid = new_uid
                        record.href = entry.href
                        record.etag = entry.etag
                        record.sha256 = _sha256_text(saved_item.serialize())
                        record.result = RESULT_SAVED_AS
                        used_hrefs.add(entry.href)
                        used_uids.add(new_uid)
                        batch_primary[new_uid] = entry
                        logger.debug(
                            "Calendar import saved duplicate UID %r as %r",
                            record.uid, new_uid)
                        continue

                    raise CalendarImportError(
                        "Unsupported duplicate policy %r" % policy)
                except Exception as exc:
                    logger.exception(
                        "Calendar import record %d (%s) failed",
                        record.index, record.uid)
                    record.result = RESULT_FAILED
                    record.error = "%s: %s" % (type(exc).__name__, exc)

    report.finished_at = _now_iso()
    report.duration_seconds = time.perf_counter() - started_perf
    if report_path is not None:
        report.report_path = report.write_json(report_path)
    logger.info(
        "Calendar import finished in %.3fs: %s",
        report.duration_seconds, report.summary())
    return report


def import_calendar_file(
        file_path: PathLike, collection_path: PathLike,
        configuration: Optional[radicale_config.Configuration] = None,
        **kwargs: Any) -> ImportReport:
    """Import one calendar file; see :func:`import_calendar_files`."""

    return import_calendar_files(
        [file_path], collection_path, configuration, **kwargs)
