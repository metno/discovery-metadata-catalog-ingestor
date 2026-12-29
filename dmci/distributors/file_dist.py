"""
DMCI : File Distributor
=======================

Copyright 2021 MET Norway

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
"""

import logging
import os
import shutil
import uuid

from dmci.distributors.distributor import DistCmd, Distributor

logger = logging.getLogger(__name__)


def get_folder_names(file_uuid):
    """Return the three archive folder names derived from a UUID."""
    lvl_a = f"arch_{file_uuid.hex[7]}"
    lvl_b = f"arch_{file_uuid.hex[6]}"
    lvl_c = f"arch_{file_uuid.hex[5]}"

    return lvl_a, lvl_b, lvl_c


class FileDist(Distributor):
    """Distributor that archives and deletes MMD files on disk."""

    def __init__(self, cmd, xml_file=None, metadata_uuid=None, **kwargs):
        super().__init__(cmd, xml_file, metadata_uuid, **kwargs)

    def _command_handlers(self):
        """Map each command to the function that handles it."""
        return {
            DistCmd.INSERT: self._add_to_archive,
            DistCmd.UPDATE: self._add_to_archive,
            DistCmd.DELETE: self._delete_from_archive,
        }

    ##
    #  Internal Functions
    ##

    def _add_to_archive(self):
        """Add the xml file to the archive."""
        jobs_dir = self._conf.file_archive_path
        if jobs_dir is None:
            logger.error("No 'file_archive_path' set")
            return False, "Internal error"

        if self._worker is None:
            logger.error("No worker object sent to file_dist")
            return False, "Internal error"

        file_uuid = self._worker.file_metadata_id
        if not isinstance(file_uuid, uuid.UUID):
            msg = "No valid metadata_identifier provided, cannot archive file"
            logger.error(msg)
            return False, msg

        file_name, arch_path = self._make_full_path(file_uuid)
        arch_file = os.path.join(arch_path, file_name)

        status, error = self._archive_action(arch_file, file_name)
        if error is not None:
            return False, error
        error = self._copy_to_archive(arch_path, arch_file, file_name)
        if error is not None:
            return False, error

        msg = f"{status.title()} file: {file_name}"
        logger.info(msg)

        return True, msg

    def _archive_action(self, arch_file, file_name):
        """Determine whether the file is added or replaced.

        Returns
        -------
        tuple of (str or None, str or None)
            The action ("added" or "replaced") and an error message,
            of which exactly one is None.
        """
        exists = os.path.isfile(arch_file)
        if exists and self._cmd == DistCmd.INSERT:
            logger.error("File already exists: %s", arch_file)
            return None, f"File already exists: {file_name}"
        if not exists and self._cmd == DistCmd.UPDATE:
            logger.error("Cannot update non-existing file: %s", arch_file)
            return None, f"Cannot update non-existing file: {file_name}"
        return ("replaced" if exists else "added"), None

    def _copy_to_archive(self, arch_path, arch_file, file_name):
        """Create the archive folders and copy the file.

        Returns
        -------
        str or None
            An error message if archiving failed, otherwise None.
        """
        try:
            os.makedirs(arch_path, exist_ok=True)
            logger.info("Created folder: %s", arch_path)
        except OSError as e:
            logger.error("Could not make folder(s): %s", arch_path)
            logger.error(str(e))
            return f"Failed to archive file: {file_name}"

        try:
            shutil.copy2(self._xml_file, arch_file)
        except OSError as e:
            logger.error("Failed to archive file src: %s", self._xml_file)
            logger.error("Failed to archive file dst: %s", arch_file)
            logger.error(str(e))
            return f"Failed to archive file: {file_name}"
        return None

    def _delete_from_archive(self):
        """Delete a file from the archive."""
        file_uuid = self._metadata_uuid
        if not isinstance(file_uuid, uuid.UUID):
            msg = "No valid metadata_identifier provided, cannot delete file"
            logger.error(msg)
            return False, msg

        file_name, arch_path = self._make_full_path(file_uuid)
        arch_file = os.path.join(arch_path, file_name)

        if os.path.isfile(arch_file):
            try:
                os.unlink(arch_file)
            except OSError as e:
                logger.error("Failed to delete file: %s", arch_file)
                logger.error(str(e))
                return False, f"Failed to delete file: {file_name}"
        else:
            logger.error("File not found: %s", arch_file)
            return False, f"File not found: {file_name}"

        return True, f"Deleted file: {file_name}"

    def _make_full_path(self, file_uuid):
        """Make the file name and path for a file with a given uuid."""
        lvl_a, lvl_b, lvl_c = get_folder_names(file_uuid)

        file_name = str(file_uuid) + ".xml"
        arch_path = os.path.join(self._conf.file_archive_path, lvl_a, lvl_b, lvl_c)

        return file_name, arch_path

# END Class FileDist
