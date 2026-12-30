"""
DMCI : API App Class
====================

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
import sys
import time
import uuid
import shutil
import traceback

from flask import Flask, request
from lxml import etree
from prometheus_client import Counter

import dmci
from dmci.api.worker import Worker

logger = logging.getLogger(__name__)

OK_RETURN = "Everything is OK"

FILE_DIST_FAIL = Counter("failed_file_dist", "Number of failed file_dist", ["path"])
CSW_DIST_FAIL = Counter("failed_pycsw_dist", "Number of failed csw_dist", ["path"])
SOLR_DIST_FAIL = Counter("failed_solr_dist", "Number of failed solr_dist", ["path"])


class App(Flask):
    """The DMCI Flask application with its API endpoints."""

    def __init__(self):
        super().__init__(__name__)
        self._conf = dmci.CONFIG

        self._check_required_config()
        self._xsd_obj = self._load_xsd()
        self._register_routes()

    def _check_required_config(self):
        """Exit if any config parameter required by the app is missing."""
        for name in ("distributor_cache", "mmd_xsd_path", "path_to_parent_list"):
            if getattr(self._conf, name) is None:
                logger.error("Parameter %s in config is not set", name)
                sys.exit(1)

    def _load_xsd(self):
        """Create the XML Validator Object, or exit if it cannot be parsed."""
        try:
            return etree.XMLSchema(etree.parse(self._conf.mmd_xsd_path))
        except (etree.LxmlError, OSError) as e:
            logger.critical("XML Schema could not be parsed: %s", self._conf.mmd_xsd_path)
            logger.critical(str(e))
            sys.exit(1)

    @staticmethod
    def _count_failures(failed):
        """Increment the metrics counters of the failed distributors."""
        if not failed:
            return
        logger.info("failed %s", failed)
        counters = {"file": FILE_DIST_FAIL, "pycsw": CSW_DIST_FAIL, "solr": SOLR_DIST_FAIL}
        for name, counter in counters.items():
            if name in failed:
                counter.labels(path=request.path).inc()

    def _register_routes(self):
        """Set up the api entry points."""

        @self.route("/v1/create", methods=["POST"])
        @self.route("/v1/insert", methods=["POST"])
        def post_insert():
            msg, code, failed = self._insert_update_method_post("insert", request)
            self._count_failures(failed)
            return self._format_msg_return(msg), code

        @self.route("/v1/update", methods=["POST"])
        def post_update():
            msg, code, failed = self._insert_update_method_post("update", request)
            self._count_failures(failed)
            return self._format_msg_return(msg), code

        @self.route("/v1/delete/<metadata_id>", methods=["POST"])
        def post_delete(metadata_id=None):
            """Process delete command."""
            md_namespace, md_uuid, err = self._check_metadata_id(
                metadata_id, self._conf.env_string
            )

            if err is not None:
                logger.error(err)

            if md_uuid is not None:
                worker = Worker(
                    "delete",
                    None,
                    self._xsd_obj,
                    md_uuid=md_uuid,
                    md_namespace=md_namespace,
                )
                err, _failed = self._distributor_wrapper(worker)
            else:
                return self._format_msg_return(err), 400

            if err:
                return self._format_msg_return(err), 500
            return self._format_msg_return(OK_RETURN), 200

        @self.route("/v1/validate", methods=["POST"])
        def post_validate():
            """Process validate command."""
            msg, code = self._validate_method_post(request)
            return self._format_msg_return(msg), code

    ##
    #  Internal Functions
    ##

    def _format_msg_return(self, msg):
        """Formats the return message depending on its type and ensures
        that it has proper line breaks for usage with curl.
        """
        fmt_msg = ""
        if isinstance(msg, list):
            fmt_msg = "\n".join(msg)
        else:
            fmt_msg = str(msg)
        return fmt_msg.rstrip() + "\n"

    def _request_size_error(self, req):
        """Return a response tuple if the request has no data or is too large."""
        if req.content_length is None:
            return "There is no data sent to the api", 202, None
        if req.content_length > self._conf.max_permitted_size:
            return (
                f"The file is larger than maximum size: {self._conf.max_permitted_size}",
                413,
                None,
            )
        return None

    def _insert_update_method_post(self, cmd, req):
        """Process insert or update command requests."""
        size_error = self._request_size_error(req)
        if size_error is not None:
            return size_error

        data = req.get_data()

        # Cache the job file
        file_uuid = uuid.uuid4()
        full_path = os.path.join(self._conf.distributor_cache, f"{file_uuid}.xml")
        reject_path = os.path.join(self._conf.rejected_jobs_path, f"{file_uuid}.xml")
        msg, code = self._persist_file(data, full_path)
        if code != 200:
            self._discard_file(full_path)
            return msg, code, None

        # Any unexpected error must not leave the job file in the cache folder
        try:
            return self._process_job(cmd, data, full_path, reject_path, file_uuid)
        except Exception as e:
            logger.exception("Unexpected error while processing %s", full_path)
            reason = f"Unexpected error: {type(e).__name__}: {e}\n{traceback.format_exc()}"
            self._handle_persist_file(False, full_path, reject_path, reason)
            return f"Unexpected error while processing {file_uuid}.xml", 500, None

    def _process_job(self, cmd, data, full_path, reject_path, file_uuid):
        """Validate and distribute a cached job file, and handle the
        file afterwards.
        """
        # Run the validator
        worker = Worker(
            cmd,
            full_path,
            self._xsd_obj,
            path_to_parent_list=self._conf.path_to_parent_list,
        )
        valid, msg, data_ = worker.validate(data)
        if not valid:
            msg += f"\n Rejected persistent file : {file_uuid}.xml \n "
            self._handle_persist_file(False, full_path, reject_path, msg)
            return msg, 400, None

        # Check if the data from the request was modified in worker.validate().
        # If so we will need to write the modified data to disk.
        if data != data_:
            msg, code = self._persist_file(data_, full_path)
            if code != 200:
                self._handle_persist_file(False, full_path, reject_path, msg)
                return msg, code, None

        # Run the distributors
        err, failed = self._distributor_wrapper(worker)

        if err:
            msg = "\n".join(err)
            self._handle_persist_file(False, full_path, reject_path, msg)
            return msg, 500, failed
        self._handle_persist_file(True, full_path)
        return OK_RETURN, 200, None

    def _validate_method_post(self, req):
        """Only run the validator for submitted file."""
        if req.content_length > self._conf.max_permitted_size:
            return (
                f"The file is larger than maximum size: {self._conf.max_permitted_size}",
                413,
            )

        data = req.get_data()

        # Cache the job file
        file_uuid = uuid.uuid4()
        full_path = os.path.join(self._conf.distributor_cache, f"{file_uuid}.xml")
        msg, code = self._persist_file(data, full_path)
        if code != 200:
            self._discard_file(full_path)
            return msg, code

        # Run the validator
        worker = Worker(
            "none",
            full_path,
            self._xsd_obj,
            path_to_parent_list=self._conf.path_to_parent_list,
        )
        error = None
        try:
            valid, msg, data = worker.validate(data)
        except Exception as e:
            logger.exception("Unexpected error while validating %s", full_path)
            error = f"{type(e).__name__}: {e}"
        finally:
            self._handle_persist_file(True, full_path)

        if error is not None:
            return f"Unexpected error while validating the file: {error}", 500
        if valid:
            return OK_RETURN, 200
        return msg, 400

    def _distributor_wrapper(self, worker):
        """Run the distributors and handle and parse the results and
        parse and combine any error messages.
        """
        err = []
        status, valid, _, failed, skipped, failed_msg = worker.distribute()
        if not status:
            err.append("The following distributors failed: " + ", ".join(failed))
            for name, reason in zip(failed, failed_msg):
                err.append(f" - {name}: {reason}")

        if not valid:
            err.append("The following jobs were skipped: " + ", ".join(skipped))

        return err, failed

    @staticmethod
    def _check_metadata_id(metadata_id, env_string=None):
        """Check that the metadata_id is structured as
        namespace:UUID, that the uuid part is of type UUID, and that
        the namespace is correct.
        """
        # Initialize variables
        md_namespace, md_uuid, err = None, None, None

        # Split metadata_id in namespace and uuid parts and, as such,
        # also check the structure
        try:
            md_namespace, uuid_str = metadata_id.split(":")
        except ValueError as e:
            # E.g., if namespace is missing, or there are more than
            # one colon
            logger.error(str(e))
            return None, None, "Input must be structured as <namespace>:<uuid>."

        # Check if the provided uuid is a valid UUID.
        try:
            md_uuid = uuid.UUID(uuid_str)
        except ValueError as e:
            logger.error(str(e))
            return None, None, f"Cannot convert to UUID: {uuid_str}"

        # Check that the namespace is correct
        if env_string is None:  # we are in prod
            if ".staging" in md_namespace or ".dev" in md_namespace:
                return (
                    None,
                    None,
                    f"Dataset metadata_id namespace is wrong for production: {md_namespace}"
                )
        else:
            env = md_namespace.split(".")[-1]
            if env_string != env:
                return None, None, f"Dataset metadata_id namespace is wrong: {env}"

        # We could also check the namespace if self._conf.env_string is
        # None but then we need to assume that the namespace is composed
        # of two strings with a punctuation mark between them, like
        # "no.met". This is not necessarily the case, so we should
        # probably not test it...

        return md_namespace, md_uuid, err

    @staticmethod
    def _handle_persist_file(status, full_path, reject_path=None, reject_reason=""):
        """Handle the persistent file after it has been processed based
        on the status of the process. If successful, the file is just
        deleted. If not, the file is saved in a rejected folder for
        later manual inspection.
        """
        if status:
            try:
                os.unlink(full_path)
            except (OSError, TypeError) as e:
                logger.error("Failed to unlink processed file: %s", full_path)
                logger.error(str(e))
                return False

        else:
            try:
                shutil.copy(full_path, reject_path)

            # If source and destination are same
            except shutil.SameFileError as e:
                logger.error(
                    "Source and destination represents the same file. %s -> %s",
                    full_path,
                    reject_path,
                )
                logger.error(str(e))
                return False

            # If there is any permission issue
            except PermissionError as e:
                logger.error("Permission denied")
                logger.error(str(e))
                App._discard_file(full_path)
                return False

            # Handle other possible exceptions
            except shutil.Error as e:
                logger.error("Something failed moving the rejected file.")
                logger.error(str(e))
                App._discard_file(full_path)
                return False

            # E.g., a full disk or a missing rejected folder
            except OSError as e:
                logger.error("Failed to copy the file to the rejected folder.")
                logger.error(str(e))
                App._discard_file(full_path)
                return False

            else:
                App._discard_file(full_path)

            reason_path = reject_path[:-3] + "txt"
            timestamp = time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime())
            try:
                with open(reason_path, mode="w", encoding="utf-8") as ofile:
                    ofile.write(f"[{timestamp}] {reject_reason}")
            except (OSError, TypeError) as e:
                logger.error("Failed to write rejected reason to file: %s", reason_path)
                logger.error(str(e))
                return False

        return True

    @staticmethod
    def _discard_file(full_path):
        """Remove a job file from the cache folder so that it does not
        accumulate there. Used when the file cannot be kept in the
        rejected folder.
        """
        try:
            if full_path is not None and os.path.isfile(full_path):
                os.unlink(full_path)
                logger.debug("Removed job file from cache folder: %s", full_path)
        except Exception as e:
            logger.error("Failed to remove job file: %s", full_path)
            logger.error(str(e))
            return False
        return True

    @staticmethod
    def _persist_file(data, full_path):
        """Write the persistent file."""
        try:
            with open(full_path, "wb") as queuefile:
                queuefile.write(data)

        except (OSError, TypeError) as e:
            logger.error(str(e))
            return "Cannot write xml data to cache file", 507

        return OK_RETURN, 200


# END Class App
