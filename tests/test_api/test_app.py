"""
DMCI : Api Test
=================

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
import re
import uuid

import flask
import pytest
from lxml import etree
from prometheus_client import REGISTRY
from tools import (
    causeOSError,
    causePermissionError,
    causeSameFileError,
    causeShUtilError,
    readFile,
    writeFile,
)

from dmci.api import App
from dmci.api.app import MMD_V3_WARNING

MOCK_XML = b"<xml />"
MOCK_XML_MOD = b"<xml mod />"


@pytest.fixture(scope="function")
def client(tmpDir, tmpConf, mockXsd, mockXslt, monkeypatch):
    """Create an instance of the API."""
    workDir = os.path.join(tmpDir, "api")
    rejectDir = os.path.join(tmpDir, "api", "rejected")
    if not os.path.isdir(workDir):
        os.mkdir(workDir)

    monkeypatch.setattr("dmci.CONFIG", tmpConf)
    tmpConf.distributor_cache = workDir
    tmpConf.rejected_jobs_path = rejectDir
    tmpConf.mmd_xsd_path = mockXsd
    tmpConf.mmd_v3_to_v4_xsl_path = mockXslt
    tmpConf.path_to_parent_list = mockXsd

    app = App()
    assert app._conf.distributor_cache == workDir

    with app.test_client() as client:
        yield client


@pytest.mark.api
def testApiApp_Init(tmpConf, tmpDir, mockXsd, mockXslt, monkeypatch):
    """Test if app fails if distributor_cache, mmd_xsd_path or
    mmd_v3_to_v4_xsl_path are not given in the config, or if the
    schema or the converter cannot be parsed.
    """
    monkeypatch.setattr("dmci.CONFIG", tmpConf)

    tmpConf.distributor_cache = None
    tmpConf.mmd_xsd_path = None
    with pytest.raises(SystemExit) as sysExit:
        App()

    assert sysExit.type == SystemExit
    assert sysExit.value.code == 1

    tmpConf.distributor_cache = tmpDir
    tmpConf.mmd_xsd_path = None
    with pytest.raises(SystemExit) as sysExit:
        App()
    assert sysExit.type == SystemExit
    assert sysExit.value.code == 1

    # Check Invalid XML Schema
    failXsd = os.path.join(tmpDir, "app_invalid.xsd")
    writeFile(failXsd, "blablabla")
    tmpConf.mmd_xsd_path = failXsd
    with pytest.raises(SystemExit) as sysExit:
        App()

    # Check missing and invalid MMD v3 to v4 converter
    tmpConf.mmd_xsd_path = mockXsd
    tmpConf.path_to_parent_list = mockXsd
    tmpConf.mmd_v3_to_v4_xsl_path = None
    with pytest.raises(SystemExit) as sysExit:
        App()
    assert sysExit.value.code == 1

    failXslt = os.path.join(tmpDir, "app_invalid.xsl")
    writeFile(failXslt, "<notxslt />")
    tmpConf.mmd_v3_to_v4_xsl_path = failXslt
    with pytest.raises(SystemExit) as sysExit:
        App()
    assert sysExit.value.code == 1

    tmpConf.mmd_v3_to_v4_xsl_path = mockXslt
    assert isinstance(App(), App)


# END Test testApiApp_Init


@pytest.mark.api
def testApiApp_EndPoints(client):
    """Test requests to endpoints not in use."""
    assert client.get("/").status_code == 404
    assert client.get("/v1/").status_code == 404

    # Get method is not allowed
    assert client.get("/v1/insert").status_code == 405
    assert client.get("/v1/update").status_code == 405
    assert client.get("/v1/validate").status_code == 405

    # Bare delete command is not allowed
    assert client.post("/v1/delete").status_code == 404


# END Test testApiApp_EndPoints


class MockException:
    def __init__(self, *args, **kwargs):
        raise OSError


@pytest.mark.api
def testApiApp_EndPoints_Exception(tmpDir, tmpConf, mockXsd, mockXslt, monkeypatch):
    """Test requests to endpoints Exception."""
    workDir = os.path.join(tmpDir, "api")
    rejectDir = os.path.join(tmpDir, "api", "rejected")
    if not os.path.isdir(workDir):
        os.mkdir(workDir)
    if not os.path.isdir(rejectDir):
        os.mkdir(rejectDir)
    monkeypatch.setattr("dmci.CONFIG", tmpConf)

    tmpConf.distributor_cache = workDir
    tmpConf.rejected_jobs_path = rejectDir
    tmpConf.mmd_xsd_path = mockXsd
    tmpConf.mmd_v3_to_v4_xsl_path = mockXslt
    tmpConf.path_to_parent_list = mockXsd
    monkeypatch.setattr("lxml.etree.XMLSchema", MockException)
    with pytest.raises(SystemExit):
        App()


# END Test testApiApp_EndPoints_Exception


@pytest.mark.api
def testApiApp_InsertUpdateRequests(client, monkeypatch):
    """Test api insert and update requests."""
    assert isinstance(client, flask.testing.FlaskClient)

    # Test sending 3MB of data
    tooLargeFile = bytes(3000000)
    assert client.post("/v1/insert", data=tooLargeFile).status_code == 413
    assert client.post("/v1/update", data=tooLargeFile).status_code == 413

    # Test sending 0B of data
    noFile = bytes(0)
    assert client.post("/v1/insert", data=noFile).status_code == 202
    assert client.post("/v1/update", data=noFile).status_code == 202

    # Fail caching the file
    with monkeypatch.context() as mp:
        mp.setattr("builtins.open", causeOSError)
        assert client.post("/v1/insert", data=MOCK_XML).status_code == 507
        assert client.post("/v1/update", data=MOCK_XML).status_code == 507

    # Data is valid
    with monkeypatch.context() as mp:
        mp.setattr("dmci.api.app.Worker.validate", lambda *a: (True, "", MOCK_XML))
        assert client.post("/v1/insert", data=MOCK_XML).status_code == 200
        assert client.post("/v1/update", data=MOCK_XML).status_code == 200

        # Data is valid and gets modified by validate
        mp.setattr("dmci.api.app.Worker.validate", lambda *a: (True, "", MOCK_XML_MOD))
        assert client.post("/v1/insert", data=MOCK_XML).status_code == 200
        assert client.post("/v1/update", data=MOCK_XML).status_code == 200

    # first _persist_file fails
    with monkeypatch.context() as mp:
        mp.setattr("dmci.api.app.Worker.validate", lambda *a: (True, "", MOCK_XML))
        mp.setattr(
            "dmci.api.app.App._persist_file",
            lambda *a: ("Failed to write the file", 666),
        )
        assert client.post("/v1/insert", data=MOCK_XML).status_code == 666
        assert client.post("/v1/update", data=MOCK_XML).status_code == 666

    # first _persist_file works
    with monkeypatch.context() as mp:
        mp.setattr("dmci.api.app.Worker.validate", lambda *a: (True, "", MOCK_XML))
        mp.setattr(
            "dmci.api.app.App._persist_file", lambda *a: ("Everything is OK", 200)
        )
        assert client.post("/v1/insert", data=MOCK_XML).status_code == 200
        assert client.post("/v1/update", data=MOCK_XML).status_code == 200

    # Data is not valid
    with monkeypatch.context() as mp:
        mp.setattr("dmci.api.app.Worker.validate", lambda *a: (False, "", MOCK_XML))
        assert client.post("/v1/insert", data=MOCK_XML).status_code == 400
        assert client.post("/v1/update", data=MOCK_XML).status_code == 400

    # Data is valid, distribute fails
    with monkeypatch.context() as mp:
        f = ["A", "B"]
        s = ["C"]
        e = ["Reason A", "Reason B"]
        mp.setattr("dmci.api.app.Worker.validate", lambda *a: (True, "", MOCK_XML))
        mp.setattr(
            "dmci.api.app.Worker.distribute", lambda *a: (False, False, [], f, s, e)
        )

        response = client.post("/v1/insert", data=MOCK_XML)
        assert response.status_code == 500
        assert response.data == (
            b"The following distributors failed: A, B\n"
            b" - A: Reason A\n"
            b" - B: Reason B\n"
            b"The following jobs were skipped: C\n"
        )

        response = client.post("/v1/update", data=MOCK_XML)
        assert response.status_code == 500
        assert response.data == (
            b"The following distributors failed: A, B\n"
            b" - A: Reason A\n"
            b" - B: Reason B\n"
            b"The following jobs were skipped: C\n"
        )

    # Distribution fails, metrics are incremented
    with monkeypatch.context() as mp:
        f = ["file", "solr", "pycsw"]
        s = ["C"]
        e = ["Reason A", "Reason B", "Reason C"]
        mp.setattr("dmci.api.app.Worker.validate", lambda *a: (True, "", MOCK_XML))
        mp.setattr(
            "dmci.api.app.Worker.distribute", lambda *a: (False, False, [], f, s, e)
        )

        response = client.post("/v1/insert", data=MOCK_XML)
        after_file = REGISTRY.get_sample_value(
            "failed_file_dist_total", {"path": "/v1/insert"}
        )
        after_csw = REGISTRY.get_sample_value(
            "failed_pycsw_dist_total", {"path": "/v1/insert"}
        )
        after_solr = REGISTRY.get_sample_value(
            "failed_solr_dist_total", {"path": "/v1/insert"}
        )
        assert after_file == 1
        assert after_csw == 1
        assert after_solr == 1

        response = client.post("/v1/update", data=MOCK_XML)
        after_file = REGISTRY.get_sample_value(
            "failed_file_dist_total", {"path": "/v1/update"}
        )
        after_csw = REGISTRY.get_sample_value(
            "failed_pycsw_dist_total", {"path": "/v1/update"}
        )
        after_solr = REGISTRY.get_sample_value(
            "failed_solr_dist_total", {"path": "/v1/update"}
        )
        assert after_file == 1
        assert after_csw == 1
        assert after_solr == 1

    # Data is valid, distribute OK.
    with monkeypatch.context() as mp:

        mp.setattr("dmci.api.app.Worker.validate", lambda *a: (True, "", MOCK_XML))
        mp.setattr(
            "dmci.api.app.Worker.distribute", lambda *a: (True, True, [], [], [], [])
        )
        response = client.post("/v1/insert", data=MOCK_XML)
        assert response.status_code == 200
        assert response.data == (b"Everything is OK\n")


# END Test testApiApp_InsertUpdateRequests


@pytest.mark.api
def testApiApp_PersistAgainAfterModification(client, monkeypatch):

    outputs = iter(
        [
            ("Everything is OK", 200),
            ("Failure in persisting", 666),
            ("Everything is OK", 200),
            ("Failure in persisting", 666),
        ]
    )

    @staticmethod
    def fake_output(data, full_path):
        return next(outputs)

    with monkeypatch.context() as mp:
        # Data is valid but failure to persist again after modifications
        mp.setattr("dmci.api.app.Worker.validate", lambda *a: (True, "", MOCK_XML_MOD))
        mp.setattr("dmci.api.app.App._persist_file", fake_output)
        assert client.post("/v1/insert", data=MOCK_XML).status_code == 666
        assert client.post("/v1/update", data=MOCK_XML).status_code == 666


# END Test testApiApp_PersistAgainAfterModification


@pytest.mark.api
def testApiApp_DeleteRequests(client, monkeypatch):
    """Test api delete request."""
    assert isinstance(client, flask.testing.FlaskClient)
    testUUID = "test:7278888a-96a5-4ee5-845a-2051bb8994c8"

    # Invalid UUID
    assert client.post("/v1/delete/blabla").status_code == 400
    # Valid UUID, but no namespace
    assert client.post("/v1/delete/7278888a96a54ee5845a2051bb8994c8").status_code == 400

    # Distribute fails
    with monkeypatch.context() as mp:
        f = ["A", "B"]
        s = ["C"]
        e = ["Reason A", "Reason B"]
        mp.setattr(
            "dmci.api.app.Worker.distribute", lambda *a: (False, False, [], f, s, e)
        )

        response = client.post(f"/v1/delete/{testUUID}", data=MOCK_XML)
        assert response.status_code == 500
        assert response.data == (
            b"The following distributors failed: A, B\n"
            b" - A: Reason A\n"
            b" - B: Reason B\n"
            b"The following jobs were skipped: C\n"
        )

    # Distribute ok
    with monkeypatch.context() as mp:
        mp.setattr(
            "dmci.api.app.Worker.distribute", lambda *a: (True, True, [], [], [], [])
        )
        response = client.post(f"/v1/delete/{testUUID}", data=MOCK_XML)
        assert response.status_code == 200
        assert response.data == b"Everything is OK\n"


# END Test testApiApp_DeleteRequests


@pytest.mark.api
def testApiApp_ValidateRequests(client, monkeypatch):
    """Test api validate request."""
    assert isinstance(client, flask.testing.FlaskClient)

    # Test sending 3MB of data
    tooLargeFile = bytes(3000000)
    assert client.post("/v1/validate", data=tooLargeFile).status_code == 413

    # Fail caching the file
    with monkeypatch.context() as mp:
        mp.setattr("builtins.open", causeOSError)
        assert client.post("/v1/validate", data=MOCK_XML).status_code == 507

    # Data is valid
    with monkeypatch.context() as mp:
        mp.setattr("dmci.api.app.Worker.validate", lambda *a: (True, "", MOCK_XML))
        assert client.post("/v1/validate", data=MOCK_XML).status_code == 200

    # Data is not valid
    with monkeypatch.context() as mp:
        mp.setattr("dmci.api.app.Worker.validate", lambda *a: (False, "", MOCK_XML))
        assert client.post("/v1/validate", data=MOCK_XML).status_code == 400


# END Test testApiApp_ValidateRequests


@pytest.fixture(scope="function")
def mmdClient(fncDir, filesDir, tmpConf, monkeypatch):
    """Create an instance of the API with the MMD v4 schema and the
    MMD v3 to v4 converter fetched by tests/fetch_mmd.sh.
    """
    rejectDir = os.path.join(fncDir, "rejected")
    os.mkdir(rejectDir)

    monkeypatch.setattr("dmci.CONFIG", tmpConf)
    monkeypatch.setattr("dmci.api.worker.CONFIG", tmpConf)
    tmpConf.distributor_cache = fncDir
    tmpConf.rejected_jobs_path = rejectDir
    tmpConf.mmd_xsd_path = os.path.join(filesDir, "mmd", "xsd", "mmd.xsd")
    tmpConf.mmd_v3_to_v4_xsl_path = os.path.join(
        filesDir, "mmd", "xslt", "mmdv3-to-mmdv4.xsl"
    )
    tmpConf.path_to_parent_list = os.path.join(filesDir, "mmd", "parent-uuid-list.xml")

    with App().test_client() as client:
        yield client


def readApiFile(filesDir, name):
    """Read a file from the api test files folder as bytes."""
    return bytes(readFile(os.path.join(filesDir, "api", name)), "utf-8")


@pytest.mark.api
def testApiApp_ValidateMmdV3(mmdClient, filesDir, caplog):
    """Test that the validate request converts a record from MMD v3 to
    MMD v4 only when it is not valid MMD v4, and warns about it.
    """
    # Valid MMD v4 is accepted as is, without a warning
    response = mmdClient.post("/v1/validate", data=readApiFile(filesDir, "passing.xml"))
    assert response.status_code == 200
    assert response.data == b"Everything is OK\n"

    # Valid MMD v3 with mmd:fax is converted, and accepted with a
    # warning
    with caplog.at_level(logging.WARNING, logger="dmci.api.app"):
        response = mmdClient.post(
            "/v1/validate", data=readApiFile(filesDir, "passing_mmdv3.xml")
        )
    assert response.status_code == 200
    assert response.data == f"Everything is OK\n{MMD_V3_WARNING}\n".encode()
    assert (
        "Converted MMD v3 record test.no:a1ddaf0f-cae0-4a15-9b37-3468e9cb1a2b to MMD v4"
        in caplog.text
    )

    # Legacy keyword vocabulary names are not converted, so the record
    # is rejected with the errors of the original record
    response = mmdClient.post("/v1/validate", data=readApiFile(filesDir, "failing.xml"))
    assert response.status_code == 400
    assert b"Norwegian thematic categories" in response.data
    assert MMD_V3_WARNING.encode() not in response.data

    # Data that is not XML is rejected with the parser error
    response = mmdClient.post("/v1/validate", data=b"not xml")
    assert response.status_code == 400
    assert MMD_V3_WARNING.encode() not in response.data


# END Test testApiApp_ValidateMmdV3


@pytest.mark.api
def testApiApp_ValidateMmdV3_ConversionError(mmdClient, filesDir):
    """Test that a record is rejected with its own schema errors when
    the MMD v3 to v4 conversion fails.
    """
    mmdClient.application._mmd_v3_to_v4 = etree.XSLT(etree.XML(
        '<xsl:stylesheet version="1.0" '
        'xmlns:xsl="http://www.w3.org/1999/XSL/Transform">'
        '<xsl:template match="/">'
        '<xsl:message terminate="yes">conversion failed</xsl:message>'
        "</xsl:template>"
        "</xsl:stylesheet>"
    ))
    response = mmdClient.post(
        "/v1/validate", data=readApiFile(filesDir, "passing_mmdv3.xml")
    )
    assert response.status_code == 400
    assert b"fax" in response.data
    assert MMD_V3_WARNING.encode() not in response.data


# END Test testApiApp_ValidateMmdV3_ConversionError


@pytest.mark.api
def testApiApp_InsertMmdV3(mmdClient, fncDir, filesDir, monkeypatch):
    """Test that the distributors get the converted MMD v4 record, and
    that a rejected record is kept as it was sent.
    """
    jobFiles = []

    def captureJob(self, worker):
        names = [name for name in os.listdir(fncDir) if name.endswith(".xml")]
        assert len(names) == 1
        jobFiles.append(readFile(os.path.join(fncDir, names[0])))
        return [], []

    monkeypatch.setattr("dmci.api.app.App._distributor_wrapper", captureJob)

    response = mmdClient.post("/v1/insert", data=readApiFile(filesDir, "passing_mmdv3.xml"))
    assert response.status_code == 200
    assert response.data == f"Everything is OK\n{MMD_V3_WARNING}\n".encode()
    assert len(jobFiles) == 1
    assert "<mmd:fax>" not in jobFiles[0]
    assert "Changed version of metadata standard to MMD v4" in jobFiles[0]
    assert "<mmd:type>Dataset landing page</mmd:type>" in jobFiles[0]

    failing = readApiFile(filesDir, "failing.xml")
    response = mmdClient.post("/v1/insert", data=failing)
    assert response.status_code == 400
    assert len(jobFiles) == 1
    rejectDir = os.path.join(fncDir, "rejected")
    rejected = [name for name in os.listdir(rejectDir) if name.endswith(".xml")]
    assert len(rejected) == 1
    with open(os.path.join(rejectDir, rejected[0]), "rb") as rejectedFile:
        assert rejectedFile.read() == failing


# END Test testApiApp_InsertMmdV3


@pytest.mark.api
def testApiApp_PersistFile(tmpDir, monkeypatch):
    """Test the persistent file writer function."""
    assert App._persist_file(MOCK_XML, None)[1] == 507

    outFile = os.path.join(tmpDir, "app_persist_file.xml")

    with monkeypatch.context() as mp:
        mp.setattr("builtins.open", causeOSError)
        assert App._persist_file(MOCK_XML, outFile)[1] == 507
        assert not os.path.isfile(outFile)

    assert App._persist_file(MOCK_XML, outFile)[1] == 200
    assert os.path.isfile(outFile)


# END Test testApiApp_PersistFile


@pytest.mark.api
def testApiApp_CheckMetadataId():
    testUUID = "7278888a-96a5-4ee5-845a-2051bb8994c8"
    correct_UUID = uuid.UUID(testUUID)

    # Correct with namespace
    assert App._check_metadata_id("test:" + testUUID) == ("test", correct_UUID, None)

    # Without namespace
    assert App._check_metadata_id(testUUID) == (
        None,
        None,
        "Input must be structured as <namespace>:<uuid>.",
    )
    # With namespace, but not in accordance with the defined env_string
    assert App._check_metadata_id("test:" + testUUID, env_string="TEST") == (
        None,
        None,
        "Dataset metadata_id namespace is wrong: test",
    )

    # With namespace but the wrong one for prod environment
    assert App._check_metadata_id("test.dev:"+testUUID, env_string=None) == (
        None,
        None,
        "Dataset metadata_id namespace is wrong for production: test.dev",
    )
    assert App._check_metadata_id("test.staging:"+testUUID) == (
        None,
        None,
        "Dataset metadata_id namespace is wrong for production: test.staging",
    )

    # With namespace, defined env_string, but present in call
    assert App._check_metadata_id("test.TEST:" + testUUID, env_string="TEST") == (
        "test.TEST",
        correct_UUID,
        None,
    )

    # Test with namespace, but malformed UUID
    out = App._check_metadata_id("test:blabla")
    assert out[0] is None
    assert out[1] is None
    assert out[2] == "Cannot convert to UUID: blabla"

    out = App._check_metadata_id("test:wrong:7278888a96a54ee5845a2051bb8994c8")
    assert out[0] is None
    assert out[1] is None
    assert out[2] == "Input must be structured as <namespace>:<uuid>."


@pytest.mark.api
def testApiApp_HandlePersistFile(caplog, fncDir, monkeypatch):
    """Test the persistent file handler function."""
    rejectDir = os.path.join(fncDir, "rejected")
    testFile = os.path.join(fncDir, "test.xml")
    rejectFile = os.path.join(rejectDir, "test.xml")
    errorFile = os.path.join(rejectDir, "test.txt")

    os.mkdir(rejectDir)
    assert os.path.isdir(rejectDir)

    # Status OK
    # =========

    # Invalid full_path
    caplog.clear()
    assert App._handle_persist_file(True, None) is False
    assert "Failed to unlink processed file" in caplog.text

    # Valid full path, and delete
    writeFile(testFile, "<xml />")
    assert os.path.isfile(testFile)
    assert App._handle_persist_file(True, testFile) is True
    assert not os.path.isfile(testFile)

    # Status NOK
    # ==========

    # Fail move to rejected samefile error
    writeFile(testFile, "<xml />")
    assert os.path.isfile(testFile)
    caplog.clear()
    with monkeypatch.context() as mp:
        mp.setattr("shutil.copy", causeSameFileError)
        assert App._handle_persist_file(False, testFile, testFile, "Error") is False
        assert "Source and destination represents the same file" in caplog.text

    # Fail move to rejected permission error
    writeFile(testFile, "<xml />")
    assert os.path.isfile(testFile)
    caplog.clear()
    with monkeypatch.context() as mp:
        mp.setattr("shutil.copy", causePermissionError)
        assert App._handle_persist_file(False, testFile, rejectFile, "Error") is False
        assert "Permission denied" in caplog.text

    # Fail move to rejected generic error
    writeFile(testFile, "<xml />")
    assert os.path.isfile(testFile)
    caplog.clear()
    with monkeypatch.context() as mp:
        mp.setattr("shutil.copy", causeShUtilError)
        assert App._handle_persist_file(False, testFile, rejectFile, "Error") is False
        assert "Something failed moving the rejected file" in caplog.text

    # Successful move to rejected
    writeFile(testFile, "<xml />")
    assert os.path.isfile(testFile)
    assert App._handle_persist_file(False, testFile, rejectFile, "Error") is True
    assert not os.path.isfile(testFile)
    assert os.path.isfile(rejectFile)
    assert os.path.isfile(errorFile)
    assert re.fullmatch(
        r"\[\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2} UTC\] Error", readFile(errorFile)
    )


@pytest.mark.api
def testApiApp_HandlePersistFile_fail2write_reason(caplog, fncDir, monkeypatch):
    """Test that _handle_persist_file catches the error if it fails
    to open the reject file (that should provide the reason for
    failing to write the persist file to the rejected folder).
    """
    import builtins

    # Fail writing error file
    rejectDir = os.path.join(fncDir, "rejected")
    full_path = os.path.join(fncDir, "test.xml")
    reject_path = os.path.join(rejectDir, "test.xml")

    os.mkdir(rejectDir)
    assert os.path.isdir(rejectDir)

    writeFile(full_path, "<xml />")
    assert os.path.isfile(full_path)
    caplog.clear()

    original_open = builtins.open

    def patched_open(*args, **kwargs):
        if "rejected/test.xml" in args[0]:
            mp.setattr("builtins.open", causeOSError)

        return original_open(*args, **kwargs)

    with monkeypatch.context() as mp:
        mp.setattr("builtins.open", patched_open)
        assert (
            App._handle_persist_file(False, full_path, reject_path, "Some reason")
            is False
        )
        assert "Failed to write rejected reason to file" in caplog.text


# END Test testApiApp_HandlePersistFile
