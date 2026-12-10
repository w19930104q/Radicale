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

import contextlib
import logging
import os
import shlex
import signal
import subprocess
import sys
from typing import Any, Iterator

from radicale import types
from radicale.log import logger
from radicale.storage.database.base import StorageBase


def _escape_hook_value(value: str) -> str:
    """Escape a value for the double-quoted shell word a placeholder feeds."""
    return (shlex.quote(value.replace("\\", "\\\\").replace('"', '\\"')
                             .replace("`", "\\`").replace("$", "\\$")))


class StoragePartLock(StorageBase):

    @types.contextmanager
    def acquire_lock(self, mode: str, user: str = "", *args,
                     **kwargs) -> Iterator[None]:
        with self._lock.acquire(mode):
            yield
            # execute hook
            if mode == "w" and self._hook:
                debug = logger.isEnabledFor(logging.DEBUG)
                # Use new process group for child to prevent terminals
                # from sending SIGINT etc.
                popen_kwargs: dict[str, Any] = {}
                if sys.platform == "win32":
                    popen_kwargs["creationflags"] = (
                        subprocess.CREATE_NEW_PROCESS_GROUP)
                elif sys.version_info < (3, 11):
                    # Process group is also used to identify child processes
                    popen_kwargs["preexec_fn"] = os.setpgrp
                else:
                    popen_kwargs["process_group"] = 0

                # optional argument
                path = kwargs.get('path', "")
                request = kwargs.get('request', "NONE")
                to_path = kwargs.get('to_path', "")
                actor = kwargs.get('actor', user)
                if to_path != "":
                    to_path = _escape_hook_value(os.path.join(
                        "collection-root",
                        to_path.removeprefix('/')))
                try:
                    command = self._hook % {
                        "path": _escape_hook_value(os.path.join(
                            "collection-root",
                            path.removeprefix('/'))),
                        "to_path": to_path,
                        "cwd": _escape_hook_value(self._filesystem_folder),
                        "request": _escape_hook_value(request),
                        "actor": _escape_hook_value(actor or "Anonymous"),
                        "user": _escape_hook_value(user or "Anonymous")
                        }
                except KeyError as e:
                    logger.error(
                        "Storage hook contains not supported placeholder %s "
                        "(skip execution of: %r)",
                        e, self._hook)
                    return

                logger.debug("Executing storage hook: '%s'", command)
                hook_cwd = self._filesystem_folder
                try:
                    p = subprocess.Popen(
                        command,
                        stdin=subprocess.DEVNULL,
                        stdout=subprocess.PIPE if debug
                        else subprocess.DEVNULL,
                        stderr=subprocess.PIPE if debug
                        else subprocess.DEVNULL,
                        shell=True, text=True, cwd=hook_cwd,
                        **popen_kwargs)
                except Exception as e:
                    logger.error(
                        "Execution of storage hook not successful on 'Popen':"
                        " %s", e)
                    return
                logger.debug("Executing storage hook started 'Popen'")
                try:
                    stdout_data, stderr_data = p.communicate()
                except BaseException as e:  # e.g. KeyboardInterrupt
                    logger.error(
                        "Execution of storage hook not successful on "
                        "'communicate': %s", e)
                    p.kill()
                    p.wait()
                    return
                finally:
                    if sys.platform != "win32":
                        # Kill remaining children identified by process group
                        with contextlib.suppress(OSError):
                            os.killpg(p.pid, signal.SIGKILL)
                logger.debug("Executing storage hook finished")
                if stdout_data:
                    logger.debug("Captured stdout from storage hook:\n%s",
                                 stdout_data)
                if stderr_data:
                    logger.debug("Captured stderr from storage hook:\n%s",
                                 stderr_data)
                if p.returncode != 0:
                    logger.error(
                        "Execution of storage hook not successful: %s",
                        subprocess.CalledProcessError(p.returncode, p.args))
                    return
