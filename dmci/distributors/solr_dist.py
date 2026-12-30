"""
DMCI : SolR Distributor
========================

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

import pysolr
from lxml import etree
from requests.auth import HTTPBasicAuth
from solrindexer import IndexMMD, MMD4SolR
from solrindexer.tools import _needs_feature_type_lookup, process_feature_type

from dmci.distributors.distributor import DistCmd, Distributor

logger = logging.getLogger(__name__)

SOLR_ERRORS = (
    pysolr.SolrError,
    OSError,
    ValueError,
    KeyError,
    TypeError,
    AttributeError,
    etree.LxmlError,
)

"""Configure log level for solrindexer
TODO: Maybe read this from env variable SOLRINDEXER_LOGLEVEL?
"""
logging.getLogger('solrindexer').setLevel(logging.WARNING)


class SolRDist(Distributor):
    """Distributor that indexes and deletes records in SolR."""

    TOTAL_DELETED = "total_deleted"
    TOTAL_INSERTED = "total_inserted"
    TOTAL_UPDATED = "total_updated"
    STATUS = (TOTAL_DELETED, TOTAL_INSERTED, TOTAL_UPDATED)

    def __init__(self, cmd, xml_file=None, metadata_uuid=None, worker=None, **kwargs):

        super().__init__(cmd, xml_file, metadata_uuid, worker, **kwargs)

        self.authentication = self._init_authentication()

        # v4.0.4 index_record passes the feature lookup tuple to
        # pysolr. Unpack it in _index_record instead.
        self._solr_init_error: str | None = None
        try:
            self.mysolr = IndexMMD(
                self._conf.solr_service_url, always_commit=False,
                authentication=self.authentication, config={"skip-feature-type": True},
            )
        except SystemExit as error:
            self._solr_init_error = (
                f"Could not initialize SolR client: {error.code}"
            )
            logger.error(self._solr_init_error)

    def _init_authentication(self):
        if self._conf.solr_username is not None and self._conf.solr_password is not None:
            return HTTPBasicAuth(self._conf.solr_username,
                                 self._conf.solr_password)
        return None

    def _command_handlers(self):
        """Map each command to the function that handles it."""
        return {
            DistCmd.INSERT: self._add,
            DistCmd.UPDATE: self._add,
            DistCmd.DELETE: self._delete,
        }

    def run(self):
        """Return a normal failure result when the SolR client did not initialize."""
        if self._solr_init_error is not None:
            if not self.is_valid():
                return False, "The run job is invalid"
            return False, self._solr_init_error
        return super().run()

    def _add(self):
        """Index to SolR."""
        try:
            mydoc = MMD4SolR(filename=self._xml_file)
        except SOLR_ERRORS as e:
            msg = f"Could not read file {self._xml_file}: {e!s}"
            logger.error(msg)
            return False, msg

        mydoc.check_mmd()  # Determine if we need to run this check.

        # Convert mmd file to solr format
        try:
            newdoc = mydoc.tosolr()
        except SOLR_ERRORS as e:
            msg = f'Could not process the file {self._xml_file}: {e!s}'
            logger.error(msg)
            return False, msg

        # Check if document already exists. Then we throw error and don't index.
        is_indexed = self.mysolr.get_dataset(newdoc['id'])

        if is_indexed is not None:
            if is_indexed['doc'] is not None and self._cmd == DistCmd.INSERT:
                msg = f"Document already exists in index, {newdoc['metadata_identifier']}"
                logger.error(msg)
                return False, msg

            if 'related_dataset' in newdoc:
                status, msg = self._index_child(newdoc)
            else:
                logger.debug("Parent/Level-1 - dataset - %s",
                             newdoc['metadata_identifier'])
                status, msg = self._index_record(
                    newdoc, add_thumbnail=False, level=1)
        else:
            msg = "Failed to insert dataset in SolR."
            logger.error(msg)
            return False, msg
        return status, msg

    def _index_child(self, newdoc):
        """Update the parent in SolR, then index the child dataset."""
        logger.debug("Child dataset with id: %s", newdoc['metadata_identifier'])
        logger.debug("Child dataset's parent's id is: %s", newdoc['related_dataset'])
        try:
            status, msg = self.mysolr.update_parent(
                newdoc['related_dataset_id'],
                fail_on_missing=self._conf.fail_on_missing_parent
            )
        except SOLR_ERRORS as e:
            msg = f"Failed to update parent in SolR.Reason: {e!s}"
            logger.error(msg)
            return False, msg
        if not status:
            return status, msg
        return self._index_record(newdoc, add_thumbnail=False, level=2)

    def _index_record(
        self, newdoc: dict, add_thumbnail: bool = False, level: int = 1
    ) -> tuple[bool, str]:
        """Enrich an OPeNDAP record and send the document to Solr."""
        try:
            if _needs_feature_type_lookup(newdoc):
                newdoc, error = process_feature_type(newdoc)
                if error:
                    logger.warning("No feature type for %s: %s", newdoc["id"], error)
            status, msg = self.mysolr.index_record(
                newdoc, addThumbnail=add_thumbnail, level=level)
            if status:
                logger.info("Indexed document %s in SolR", newdoc['metadata_identifier'])
        except SOLR_ERRORS as e:
            msg = f"Could not index file {self._xml_file}, in SolR. Reason: {e!s}"
            logger.error(msg)
            status = False
        return status, msg

    def _delete(self):
        """Delete entry with a specified metadata_id."""
        identifier = self._construct_identifier(self._worker.namespace,
                                                self._metadata_uuid)
        status, msg = self.mysolr.delete(
            identifier, commit=self._conf.commit_on_delete)
        logger.info("SolR delete status: %s. With response: %s", status, msg)
        return status, msg

# END Class SolRDist
