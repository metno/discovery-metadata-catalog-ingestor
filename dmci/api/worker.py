"""
DMCI : Worker Class
===================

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
import re
import uuid
from typing import ClassVar

from lxml import etree

from dmci import CONFIG
from dmci.distributors import FileDist, PyCSWDist, SolRDist
from dmci.tools import CheckMMD, get_metadata_id

logger = logging.getLogger(__name__)

MMD_NAMESPACE = "http://www.met.no/schema/mmd"
LANDING_PAGE_TYPE = "Dataset landing page"


class Worker:
    """Validate an MMD file and run it through the distributors."""

    CALL_MAP: ClassVar[dict] = {"file": FileDist, "pycsw": PyCSWDist, "solr": SolRDist}

    def __init__(self, cmd, xml_file, xsd_validator, **kwargs):

        self._conf = CONFIG

        # Arguments passed on to the distributors
        self._dist_args = {
            "cmd": cmd if cmd in ("insert", "update", "delete") else None,
            "xml_file": xml_file,
            # ID as given from API
            "metadata_uuid": kwargs.get("md_uuid", None),
            "path_to_parent_list": kwargs.get("path_to_parent_list", None),
        }

        self.namespace = kwargs.get("md_namespace", "")
        # Metadata ID read from file given as input to the API
        self.file_metadata_id = None
        self._file_title_en = None

        # XML Validator
        # Created by the app object as it is potentially slow to set up
        self._xsd_obj = xsd_validator

    ##
    #  Methods
    ##

    def validate(self, data):
        """Validate the xml file against the XML style definition,
        then check the information content.

        Parameters
        ----------
        data : bytes
            bytes representation of the xml data

        Returns
        -------
        valid : bool
            True if xsd and information content checks are passing
        msg : str
            Validation message
        data : bytes
            bytes representation of the xml data
        """
        # Takes in bytes-object data
        # Gives msg when both validating and not validating
        valid = False
        msg = ""
        if not isinstance(data, bytes):
            return False, "Input must be bytes type", data

        # Check xml file against XML schema definition
        try:
            valid = self._xsd_obj.validate(etree.fromstring(data))
            msg = repr(self._xsd_obj.error_log)
        except (etree.LxmlError, ValueError) as e:
            return False, str(e), data

        if valid:
            # Check information content
            valid, msg = self._check_information_content(data)
            if not valid:
                return valid, msg, data

            # Make sure that datasets in dev (e.g., no.met.dev) and
            # staging (e.g., no.met.staging) cannot be added to wrong
            # environments
            if (".dev" in self.namespace and self._conf.env_string != "dev") or (
                ".staging" in self.namespace and self._conf.env_string != "staging"
            ):
                msg = (
                    f"Namespace {self.namespace} does not match "
                    f"the env {self._conf.env_string}"
                )
                return False, msg, data

            if self._conf.env_string:
                valid, msg, data = self._append_env_string(data)
                if not valid:
                    return valid, msg, data

            # Add landing page info
            data = self._add_landing_page(
                data, self._conf.catalog_url, self.file_metadata_id
            )

        return valid, msg, data

    def _append_env_string(self, data):
        """Append the env string to the namespace in the metadata
        identifier, and in the parent block if present.

        Parameters
        ----------
        data : bytes
            bytes representation of the xml data

        Returns
        -------
        valid : bool
            False if the parent identifier is malformed
        msg : str
            Error message, empty if valid
        data : bytes
            bytes representation of the (modified) xml data
        """
        logger.debug("Identifier namespace: %s", self.namespace)
        logger.debug("Environment customization: %s", self._conf.env_string)
        ns_re_pattern = re.compile(r"\w.\w." + self._conf.env_string)

        if re.search(ns_re_pattern, self.namespace) is None:
            full_namespace = f"{self.namespace}.{self._conf.env_string}"
            data = re.sub(
                str.encode(f"<mmd:metadata_identifier>{self.namespace}"),
                str.encode(f"<mmd:metadata_identifier>{full_namespace}"),
                data,
            )
            self.namespace = full_namespace

        # Append env string to the namespace in the parent block, if present
        if not re.search(b'<mmd:related_dataset relation_type="parent">', data):
            return True, "", data

        match_parent_block = re.search(
            b'<mmd:related_dataset relation_type="parent">(.+?)</mmd:related_dataset>',
            data,
        )
        found_parent_block_content = match_parent_block.group(1).split(b":")
        if len(found_parent_block_content) != 2:
            err = f"Malformed parent dataset identifier {found_parent_block_content}"
            logger.error(err)
            return False, err, data
        old_parent_namespace = found_parent_block_content[0].decode()
        logger.debug("Parent dataset namespace: %s", old_parent_namespace)
        if re.search(ns_re_pattern, old_parent_namespace) is None:
            new_parent_namespace = f"{old_parent_namespace}.{self._conf.env_string}"
            data = re.sub(
                str.encode(
                    f'<mmd:related_dataset relation_type="parent">{old_parent_namespace}'
                ),
                str.encode(
                    f'<mmd:related_dataset relation_type="parent">{new_parent_namespace}'
                ),
                data,
            )
        return True, "", data

    def distribute(self):
        """Loop through all distributors listed in the config and call
        them in the same order.

        Returns
        -------
        status : bool
            True if all distributors ran ok
        valid : bool
            True if all distributors are valid
        called : list of str
            The names of all distributors that were called (status True)
        failed : list of str
            The names of all distributors that failed (status False)
        skipped : list of str
            The names of all distributors that were skipped (invalid)
        failed_msg : list of str
            The messages returned by the failed jobs
        """
        status = True
        valid = True
        called = []
        failed = []
        skipped = []
        failed_msg = []

        for dist in self._conf.call_distributors:
            if dist not in self.CALL_MAP:
                skipped.append(dist)
                continue
            obj = self.CALL_MAP[dist](
                self._dist_args["cmd"],
                xml_file=self._dist_args["xml_file"],
                metadata_uuid=self._dist_args["metadata_uuid"],
                worker=self,
                path_to_parent_list=self._dist_args["path_to_parent_list"],
            )
            valid &= obj.is_valid()
            if obj.is_valid():
                obj_status, obj_msg = obj.run()
                status &= obj_status
                if obj_status:
                    called.append(dist)
                else:
                    failed.append(dist)
                    failed_msg.append(obj_msg)
            else:
                skipped.append(dist)

        return status, valid, called, failed, skipped, failed_msg

    ##
    #  Internal Functions
    ##

    def _check_information_content(self, data):
        """Check the information content in the submitted file."""
        if not isinstance(data, bytes):
            return False, "Input must be bytes type"

        # Read XML file
        xml_doc = etree.fromstring(data)

        self._extract_title(xml_doc)
        valid = self._extract_metadata_id(xml_doc)
        if not valid:
            return (
                False,
                (
                    "Input MMD XML file has no valid uri:UUID metadata_identifier \n"
                    f" Title: {self._file_title_en} "
                ),
            )

        # Check XML file
        logger.info("Performing in depth checking.")
        checker = CheckMMD()
        valid = checker.full_check(xml_doc)
        if valid:
            msg = "Input MMD XML file is ok"
        else:
            _, _, err = checker.status()
            msg = (
                f"Input MMD XML file contains errors, please check your file.\n"
                f" Title: {self._file_title_en}"
            )
            if err:
                msg += "\n" + "\n".join(err)

        return valid, msg

    def _add_landing_page(self, data, catalog_url, dataset_uuid):
        """Set the dataset landing page of the MMD record in data.

        The related_information block of type "Dataset landing page"
        is rebuilt, or appended if there is none:

            <related_information>
              <type>Dataset landing page</type>
              <description/>
              <resource>{catalog_url}/dataset/{dataset_uuid}</resource>
            </related_information>

        The block follows the indentation of the record, if any.
        Returns the record as UTF-8 bytes with an XML declaration.
        """
        root = etree.fromstring(data)
        indent = self._indent_unit(root)
        block = self._find_landing_page(root)
        if block is None:
            last = root[-1]
            block = etree.SubElement(root, f"{{{MMD_NAMESPACE}}}related_information")
            if indent is not None:
                block.tail, last.tail = last.tail, root.text
        else:
            del block[:]
            block.text = None

        resource = f"{catalog_url}/dataset/{dataset_uuid}"
        for name, text in (
            ("type", LANDING_PAGE_TYPE),
            ("description", None),
            ("resource", resource),
        ):
            etree.SubElement(block, f"{{{MMD_NAMESPACE}}}{name}").text = text
        if indent is not None:
            etree.indent(block, space=indent, level=1)

        logger.info("Dataset landing page: %s", resource)
        tree = root.getroottree()
        return etree.tostring(tree, xml_declaration=True, encoding="UTF-8") + b"\n"

    @staticmethod
    def _indent_unit(root):
        """Return the indentation of the children of root, or None if
        the record is not indented.
        """
        text = root.text
        if text is None or text.strip() or "\n" not in text:
            return None
        return text.rsplit("\n", 1)[1]

    @staticmethod
    def _find_landing_page(root):
        """Return the first related_information element of type
        "Dataset landing page", or None.
        """
        for block in root.iterfind(f"{{{MMD_NAMESPACE}}}related_information"):
            block_type = block.findtext(f"{{{MMD_NAMESPACE}}}type") or ""
            if block_type.strip() == LANDING_PAGE_TYPE:
                return block
        return None

    def _extract_metadata_id(self, xml_doc):
        """Set the class variables namespace and file_metadata_id.

        Returns
        -------
        status : bool
            True if both namespace and metadata_id is found, False
            if either is missing, or if metadata_id can not be cast
            as UUID type
        """
        self.file_metadata_id = None
        self.namespace = None
        namespace, file_uuid = get_metadata_id(xml_doc)
        if file_uuid == "":
            logger.error("No UUID found in XML file")
            return False
        if namespace == "":
            logger.error("No namespace found in XML file")
            return False

        try:
            self.file_metadata_id = uuid.UUID(file_uuid)
            logger.debug("File UUID: %s", str(file_uuid))
        except ValueError as e:
            logger.error("Could not parse UUID: '%s'", str(file_uuid))
            logger.error(str(e))
            return False
        self.namespace = namespace
        return True

    def _extract_title(self, xml_doc):
        title = ""
        for xml_entry in xml_doc:
            local = etree.QName(xml_entry)
            if local.localname == "title":
                title = xml_entry.text
                logger.info("XML file title:%s", title)
                break
        if title == "":
            logger.warning("No title found in XML file")
        self._file_title_en = title


# END Class Worker
