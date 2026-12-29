"""
DMCI : Metadata Identifier Helper
==========================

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

from lxml import etree

logger = logging.getLogger(__name__)


def get_metadata_id(xml_doc):
    """Extract the metadata_identifier from the xml object.

    Returns
    -------
    namespace : str
        Namespace if this is found, otherwise empty string
    file_uuid : str
        File UUID if this is found, otherwise empty string
    """
    file_uuid = ""
    namespace = ""
    for xml_entry in xml_doc:
        local = etree.QName(xml_entry)
        if local.localname == "metadata_identifier":
            # only accept if format is uri:UUID, both need to be present
            words = xml_entry.text.split(":")
            if len(words) != 2:
                logger.error("metadata_identifier not formed as namespace:UUID")
                return "", ""
            namespace, file_uuid = words

            logger.info("XML file metadata_identifier: %s:%s", namespace, file_uuid)
            logger.debug("XML file metadata_identifier namespace: %s", namespace)
            logger.debug("XML file metadata_identifier UUID: %s", file_uuid)
            break
    return namespace, file_uuid
