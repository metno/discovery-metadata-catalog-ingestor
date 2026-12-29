"""
DMCI : Distributor Super Class
==============================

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
import uuid
from enum import Enum

from dmci import CONFIG

logger = logging.getLogger(__name__)


class DistCmd(Enum):
    """The commands supported by the distributors."""

    INSERT = 0
    UPDATE = 1
    DELETE = 2

# END Enum DistCmd


class Distributor:
    """Base class for the distributors."""

    def __init__(self, cmd, xml_file=None, metadata_uuid=None, worker=None, **kwargs):

        self._conf = CONFIG

        self._cmd = None
        self._xml_file = None
        self._path_to_parent_list = None
        self._metadata_uuid = None
        self._worker = worker

        self._valid = self._setup(
            cmd, xml_file, metadata_uuid, kwargs.get("path_to_parent_list", None)
        )

    def _setup(self, cmd, xml_file, metadata_uuid, path_to_parent_list):
        """Check the input and set the corresponding attributes.

        Returns
        -------
        bool
            True if the input is valid, otherwise False
        """
        error = self._input_error(cmd, xml_file, metadata_uuid, path_to_parent_list)
        if error is not None:
            logger.error(error)
            return False
        self._cmd = DistCmd[str(cmd).upper()]
        self._xml_file = xml_file
        self._metadata_uuid = metadata_uuid
        self._path_to_parent_list = path_to_parent_list
        return True

    @staticmethod
    def _input_error(cmd, xml_file, metadata_uuid, path_to_parent_list):
        """Return a description of the first input problem, or None."""
        tmpcmd = str(cmd).upper()
        error = None
        if tmpcmd not in DistCmd.__members__:
            error = f"Unsupported command '{cmd}'"
        elif (xml_file is None) == (metadata_uuid is None):
            error = "Either xml_file or metadata_uuid must be specified, but not both"
        elif xml_file is not None and not os.path.isfile(xml_file):
            error = f"File does not exist: {xml_file}"
        elif xml_file is None and not (
            isinstance(metadata_uuid, uuid.UUID) and metadata_uuid
        ):
            error = "Metadata identifier must be a valid UUID"
        elif path_to_parent_list is not None and not os.path.isfile(path_to_parent_list):
            error = f"File does not exist: {path_to_parent_list}"
        elif DistCmd[tmpcmd] in (DistCmd.UPDATE, DistCmd.INSERT) and xml_file is None:
            error = f"Command '{cmd}' requires `xml_file` to be specified"
        elif DistCmd[tmpcmd] == DistCmd.DELETE and metadata_uuid is None:
            error = f"Command '{cmd}' requires `metadata_uuid` to be specified"
        return error

    def _command_handlers(self):
        """Return a dict mapping DistCmd to handler; implemented in subclasses."""
        raise NotImplementedError

    def run(self):
        """Run the job handling the command of this distributor.

        Returns
        -------
        tuple of (bool, str)
            True if the insert, update or delete was successful,
            False if not, and a message.
        """
        handlers = self._command_handlers()
        if not self.is_valid():
            return False, "The run job is invalid"
        handler = handlers.get(self._cmd)
        if handler is None:
            return False, "No job was run"
        return handler()

    ##
    #  Getters
    ##

    def is_valid(self):
        """Return True if the distributor was set up with valid input."""
        return self._valid

    @staticmethod
    def _construct_identifier(namespace, metadata_id):
        """Helper function to construct identifier from namespace and
        UUID. Currently only accepts correctly formed namespaced UUID

        Parameters
        ----------
        namespace : str
            namespace for the UUID
        metadata_id : UUID or str
            UUID for the metadata-file we want to Update or Delete

        Returns
        -------
        str
            namespace:UUID or just UUID if namespace is empty.
        """
        if namespace != "":
            return namespace + ":" + str(metadata_id)
        raise ValueError("Namespace cannot be empty")
# END Class Distributor
