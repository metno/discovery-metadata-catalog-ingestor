"""
DMCI : SolR Distributor Class Test
==================================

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
import json
import uuid
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, call

import pysolr
import pytest
from lxml import etree
from solrindexer import IndexMMD
from tools import causeException

from dmci import CONFIG
from dmci.distributors import SolRDist
from dmci.distributors.distributor import DistCmd

CHILD_UUID = uuid.UUID("a1ddaf0f-cae0-4a15-9b37-3468e9cb1a2b")
CHILD_ID = f"test-no-{CHILD_UUID}"
PARENT_UUID = "64db6102-14ce-41e9-b93b-61dbb2cb8b4e"
PARENT_ID = f"test-no-{PARENT_UUID}"
MISSING = json.dumps({"doc": None})
PARENT_DOC = {"id": PARENT_ID, "metadata_identifier": f"test.no:{PARENT_UUID}", "isParent": False}
PARENT = json.dumps({"doc": PARENT_DOC})


@pytest.fixture(autouse=True)
def solr_url(monkeypatch: pytest.MonkeyPatch) -> None:
    """Provide a core URL independently of other tests loading config."""
    monkeypatch.setattr(CONFIG, "solr_service_url", "http://solr.invalid/core")


@pytest.fixture
def solr_request(monkeypatch: pytest.MonkeyPatch, solr_ping_ok: None) -> Mock:
    """Keep XML conversion and request serialization, but stay offline."""
    send = Mock()
    monkeypatch.setattr("pysolr.Solr._send_request", send)
    dataset = SimpleNamespace(attributes={"featureType": "timeSeries"})
    monkeypatch.setattr("solrindexer.tools.open_url", Mock(return_value=dataset))
    return send


@pytest.fixture
def opendap_child(filesDir: str, tmp_path: Path) -> Path:
    """Create an OPeNDAP child without the fixture's WMS endpoint."""
    tree = etree.parse(str(Path(filesDir) / "api" / "passing.xml"))
    namespaces = {"mmd": tree.getroot().nsmap["mmd"]}
    wms = tree.xpath(
        "/mmd:mmd/mmd:data_access[mmd:type='OGC WMS']", namespaces=namespaces
    )
    assert len(wms) == 1
    wms[0].getparent().remove(wms[0])
    path = tmp_path / "opendap-child.xml"
    tree.write(str(path), encoding="utf-8", xml_declaration=True)
    return path


@pytest.mark.dist
@pytest.mark.parametrize("command", ["insert", "update"])
def test_missing_parent_blocks_child(command: str, filesDir: str, solr_request: Mock) -> None:
    """Reject a child before any write if its parent is missing."""
    solr_request.side_effect = [MISSING, MISSING]
    job = SolRDist(command, xml_file=Path(filesDir) / "api" / "passing.xml")

    success, message = job.run()

    assert not success
    assert PARENT_ID in message
    assert solr_request.call_args_list == [
        call("get", f"/get?id={CHILD_ID}"),
        call("get", f"/get?id={PARENT_ID}"),
    ]


@pytest.mark.dist
def test_parent_before_child(opendap_child: Path, solr_request: Mock) -> None:
    """Flag the parent before adding the child, without committing."""
    solr_request.side_effect = [MISSING, PARENT, "{}", "{}"]
    job = SolRDist("insert", xml_file=opendap_child)

    assert job.run()[0]
    _, _, flag, add = solr_request.call_args_list
    assert flag.args[:2] == add.args[:2] == ("post", "update/")
    assert json.loads(flag.args[2]) == [{"id": PARENT_ID, "isParent": {"set": True}}]
    (child,) = json.loads(add.args[2])
    assert child["id"] == CHILD_ID
    assert child["related_dataset_id"] == PARENT_ID
    assert child["isChild"] is True
    assert child["feature_type"] == "timeSeries"


@pytest.mark.dist
def test_feature_lookup_failure(
    opendap_child: Path, solr_request: Mock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Index the child without enrichment if OPeNDAP is unavailable."""
    lookup = Mock(side_effect=OSError("offline"))
    monkeypatch.setattr("solrindexer.tools.open_url", lookup)
    parent = json.dumps({"doc": {**PARENT_DOC, "isParent": True}})
    solr_request.side_effect = [MISSING, parent, "{}"]
    job = SolRDist("update", xml_file=opendap_child)

    assert job.run()[0]
    lookup.assert_called_once()
    _, _, add = solr_request.call_args_list
    (child,) = json.loads(add.args[2])
    assert child["id"] == CHILD_ID
    assert "feature_type" not in child


@pytest.mark.dist
@pytest.mark.parametrize("command", ["insert", "update"])
def test_wms_child_is_indexed_without_lookup(
    command: str, filesDir: str, solr_request: Mock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Skip OPeNDAP lookup when the converted child also exposes WMS."""
    lookup = Mock()
    monkeypatch.setattr("solrindexer.tools.open_url", lookup)
    parent = json.dumps({"doc": {**PARENT_DOC, "isParent": True}})
    solr_request.side_effect = [MISSING, parent, "{}"]
    job = SolRDist(command, xml_file=Path(filesDir) / "api" / "passing.xml")

    assert job.run()[0]
    lookup.assert_not_called()
    _, _, add = solr_request.call_args_list
    (child,) = json.loads(add.args[2])
    assert child["id"] == CHILD_ID
    assert "feature_type" not in child


@pytest.mark.dist
def test_missing_parent_opt_out(
    filesDir: str, solr_request: Mock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Respect an explicit opt-out without creating a missing parent."""
    monkeypatch.setattr(CONFIG, "fail_on_missing_parent", False)
    solr_request.side_effect = [MISSING, MISSING, "{}"]
    job = SolRDist("insert", xml_file=Path(filesDir) / "api" / "passing.xml")

    assert job.run()[0]
    _, _, add = solr_request.call_args_list
    assert json.loads(add.args[2])[0]["id"] == CHILD_ID


@pytest.mark.dist
def test_existing_record_insert_and_update(filesDir: str, solr_request: Mock) -> None:
    """Only update may overwrite an existing record."""
    xml = Path(filesDir) / "api" / "aqua-modis-parent.xml"
    solr_request.side_effect = [PARENT, PARENT, "{}"]

    assert not SolRDist("insert", xml_file=xml).run()[0]
    solr_request.assert_called_once_with("get", f"/get?id={PARENT_ID}")
    assert SolRDist("update", xml_file=xml).run()[0]
    add = solr_request.call_args
    assert add.args[:2] == ("post", "update/")
    assert json.loads(add.args[2])[0]["id"] == PARENT_ID


@pytest.mark.dist
@pytest.mark.parametrize("commit", [False, True])
def test_delete_commit(
    commit: bool, solr_request: Mock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Commit only when requested and only after deleting the record."""
    monkeypatch.setattr(CONFIG, "commit_on_delete", commit)
    solr_request.side_effect = [json.dumps({"doc": {"id": CHILD_ID}}), "{}", "{}"]
    worker = SimpleNamespace(namespace="test.no")

    assert SolRDist("delete", metadata_uuid=CHILD_UUID, worker=worker).run()[0]
    lookup, delete, *remaining = solr_request.call_args_list
    assert lookup == call("get", f"/get?id={CHILD_ID}")
    assert delete.args[:2] == ("post", "update/")
    assert CHILD_ID in str(delete.args[2])
    assert [req.args[:2] for req in remaining] == (
        [("post", "update/?commit=true")] if commit else []
    )


class MockMMD4SolR:
    def __init__(self, *args, **kwargs):
        pass

    def check_mmd(self, *args, **kwargs):
        return None

    def tosolr(self, *args, **kwargs):
        solr_formatted = {
            'id': 'no-test-250ba38f-1081-4669-a429-f378c569db32',
            'metadata_identifier': 'no.test:250ba38f-1081-4669-a429-f378c569db32',
        }
        return solr_formatted


@pytest.fixture
def fake_index(monkeypatch):
    """Create an interface-checked index fake that records every call."""
    index = Mock(spec_set=IndexMMD)
    index.get_dataset.return_value = {"doc": None}
    index.index_record.return_value = (True, "test")
    index.update_parent.return_value = (True, "Test successful update message")
    index.delete.return_value = (True, "deleted")
    monkeypatch.setattr(
        "dmci.distributors.solr_dist.IndexMMD",
        Mock(return_value=index),
    )
    return index


@pytest.mark.dist
@pytest.mark.parametrize("level", [1, 2])
@pytest.mark.parametrize(
    ("fields", "eligible"),
    [
        ({}, False),
        ({"data_access_url_opendap": "https://example.test/data"}, True),
        (
            {
                "data_access_url_opendap": "https://example.test/data",
                "data_access_url_ogc_wms": "https://example.test/wms",
            },
            False,
        ),
        (
            {
                "data_access_url_opendap": "https://example.test/data",
                "data_access_url_ogc_wms": ["https://example.test/wms"],
            },
            False,
        ),
        (
            {
                "data_access_url_opendap": "https://example.test/data",
                "data_access_url_ogc_wms": [],
            },
            True,
        ),
        (
            {
                "data_access_url_opendap": "https://example.test/data",
                "spatial_representation": " Grid ",
            },
            False,
        ),
        (
            {
                "data_access_url_opendap": "https://example.test/data",
                "spatial_representation": "point",
            },
            True,
        ),
    ],
)
def test_feature_lookup_eligibility(
    fields: dict, eligible: bool, level: int, mockXml: str,
    fake_index: Mock, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Index all records, enriching only those eligible for lookup."""
    document = {"id": "test-id", "metadata_identifier": "test:id", **fields}
    enriched = {**document, "feature_type": "timeSeries"}
    lookup = Mock(return_value=(enriched, None))
    monkeypatch.setattr("dmci.distributors.solr_dist.process_feature_type", lookup)
    job = SolRDist("insert", xml_file=mockXml)

    assert job._index_record(document, level=level) == (True, "test")
    if eligible:
        lookup.assert_called_once_with(document)
    else:
        lookup.assert_not_called()
    fake_index.index_record.assert_called_once_with(
        enriched if eligible else document, addThumbnail=False, level=level
    )


@pytest.mark.dist
def testDistSolR_Init(tmpUUID, solr_ping_ok):
    """Test the SolRDist class init."""
    # Check that it initialises properly by running some of the simple
    # Distributor class tests
    assert SolRDist("insert", metadata_uuid=tmpUUID).is_valid() is False
    assert SolRDist("update", metadata_uuid=tmpUUID).is_valid() is False
    assert SolRDist("delete", metadata_uuid=tmpUUID).is_valid() is True
    assert SolRDist("blabla", metadata_uuid=tmpUUID).is_valid() is False


@pytest.mark.dist
@pytest.mark.parametrize("command", ["insert", "delete"])
def testDistSolR_IndexMMDExitReturnsFailure(
    command, mockXml, monkeypatch
):
    """Return an error result when the Solr client cannot initialize."""
    ping = Mock(side_effect=pysolr.SolrError("offline"))
    monkeypatch.setattr("pysolr.Solr.ping", ping)
    if command == "insert":
        distributor = SolRDist(command, xml_file=mockXml)
    else:
        distributor = SolRDist(
            command,
            metadata_uuid=uuid.UUID("250ba38f-1081-4669-a429-f378c569db32"),
            worker=SimpleNamespace(namespace="no.test"),
        )

    assert distributor.run() == (
        False,
        "Could not initialize SolR client: 1",
    )
    invalid = SolRDist("insert", metadata_uuid=uuid.uuid4())
    assert invalid.run() == (False, "The run job is invalid")
    assert ping.call_count == 2


@pytest.mark.dist
def testDistSolR_InitAuthentication(mockXml, solr_ping_ok):
    """Test the authentication initiation by
    first initiate a SolRDist without authentication, then call
    _init_authentication with new conf values
    """
    sd = SolRDist("insert", xml_file=mockXml)
    assert sd.is_valid()
    assert sd._conf.solr_username is None
    assert sd._conf.solr_password is None
    assert sd.authentication is None

    sd._conf.solr_username = "username"
    sd._conf.solr_password = "password"
    assert sd._init_authentication() is not None


@pytest.mark.dist
def testDistSolR_Run(mockXml, fake_index):
    """Test the SolRDist class run function."""

    # Initialise object, and check that it validates
    tstDist = SolRDist("insert", xml_file=mockXml)
    assert tstDist.is_valid()

    # Invalidate object and assert that the run function returns the
    # expected tuple
    tstDist._valid = False
    assert tstDist.run() == (False, "The run job is invalid")

    tstDist._valid = True

    # Different results and call counts show that each command dispatches
    # to the intended handler.
    tstDist._add = Mock(return_value=(True, "added"))
    tstDist._delete = Mock(return_value=(True, "deleted"))
    for command, result, add_count, delete_count in (
        (DistCmd.INSERT, (True, "added"), 1, 0),
        (DistCmd.UPDATE, (True, "added"), 1, 0),
        (DistCmd.DELETE, (True, "deleted"), 0, 1),
    ):
        tstDist._add.reset_mock()
        tstDist._delete.reset_mock()
        tstDist._cmd = command
        assert tstDist.run() == result
        assert tstDist._add.call_count == add_count
        assert tstDist._delete.call_count == delete_count

    tstDist._add.reset_mock()
    tstDist._delete.reset_mock()
    tstDist._cmd = 1234
    assert tstDist.run() == (False, "No job was run")
    tstDist._add.assert_not_called()
    tstDist._delete.assert_not_called()


@pytest.mark.dist
def testDistSolR_AddMMD4SolRRaisesException(mockXml, monkeypatch, solr_ping_ok):
    """ Test _add function failing on initialization of MMD4SolR
    instance.
    """
    # Initialise object, and check that it validates
    tstDist = SolRDist("insert", xml_file=mockXml)
    assert tstDist.is_valid()

    with monkeypatch.context() as mp:
        mp.setattr("dmci.distributors.solr_dist.MMD4SolR", causeException)
        assert tstDist._add() == (
            False, f"Could not read file {mockXml}: Test Exception"
        )


@pytest.mark.dist
def testDistSolR_AddSuccessful(mockXml, monkeypatch, fake_index):
    """Check the lookup and index arguments for a parent record."""
    monkeypatch.setattr("dmci.distributors.solr_dist.MMD4SolR", MockMMD4SolR)
    tstDist = SolRDist("insert", xml_file=mockXml)
    assert tstDist.is_valid()
    assert tstDist._add() == (True, "test")

    newdoc = MockMMD4SolR().tosolr()
    fake_index.get_dataset.assert_called_once_with(newdoc["id"])
    fake_index.index_record.assert_called_once_with(
        newdoc, addThumbnail=False, level=1
    )
    fake_index.update_parent.assert_not_called()

    fake_index.index_record.side_effect = causeException
    assert tstDist._add() == (
        False,
        f"Could not index file {mockXml}, in SolR. Reason: Test Exception",
    )


@pytest.mark.dist
def testDistSolR_AddFailsWithConnectionFailure(mockXml, monkeypatch, fake_index):
    """Do not index a record when the dataset lookup fails."""
    monkeypatch.setattr("dmci.distributors.solr_dist.MMD4SolR", MockMMD4SolR)
    fake_index.get_dataset.return_value = None
    tstDist = SolRDist("insert", xml_file=mockXml)

    assert tstDist._add() == (False, "Failed to insert dataset in SolR.")
    fake_index.index_record.assert_not_called()
    fake_index.update_parent.assert_not_called()


@pytest.mark.dist
def testDistSolR_AddSuccessfulWithRelatedDataset(
    mockXml, monkeypatch, fake_index
):
    """Check child indexing follows a successful parent update."""
    child_doc = {
        "id": "no-met-dev-250ba38f-1081-4669-a429-f378c569db32",
        "metadata_identifier": "no.met.dev:250ba38f-1081-4669-a429-f378c569db32",
        "related_dataset": "no.met.dev:350ba38f-1081-4669-a429-f378c569db32",
        "related_dataset_id": "no-met-dev-350ba38f-1081-4669-a429-f378c569db32",
    }
    monkeypatch.setattr("dmci.distributors.solr_dist.MMD4SolR", MockMMD4SolR)
    monkeypatch.setattr(
        MockMMD4SolR, "tosolr", lambda *args, **kwargs: dict(child_doc)
    )
    tstDist = SolRDist("insert", xml_file=mockXml)
    assert tstDist._add() == (True, "test")

    assert [item[0] for item in fake_index.method_calls] == [
        "get_dataset",
        "update_parent",
        "index_record",
    ]
    fake_index.update_parent.assert_called_once_with(
        child_doc["related_dataset_id"], fail_on_missing=True
    )
    fake_index.index_record.assert_called_once_with(
        child_doc, addThumbnail=False, level=2
    )

    fake_index.reset_mock()
    fake_index.update_parent.return_value = (False, "No parent")
    assert tstDist._add() == (False, "No parent")
    fake_index.index_record.assert_not_called()

    fake_index.update_parent.side_effect = causeException
    assert tstDist._add() == (
        False, "Failed to update parent in SolR.Reason: Test Exception"
    )
    fake_index.index_record.assert_not_called()

    fake_index.update_parent.side_effect = None
    fake_index.update_parent.return_value = (True, "parent updated")
    fake_index.index_record.side_effect = causeException
    assert tstDist._add() == (
        False,
        f"Could not index file {mockXml}, in SolR. Reason: Test Exception",
    )


@pytest.mark.dist
def testDistSolR_AddTosolrRaisesException(mockXml, monkeypatch, solr_ping_ok):
    """ Test that the _add function fails correctly when
    MMD4SolR.tosolr raises an exception.
    """
    with monkeypatch.context() as mp:
        mp.setattr("dmci.distributors.solr_dist.MMD4SolR",
                   lambda *args, **kwargs: MockMMD4SolR(*args, **kwargs))
        mp.setattr(MockMMD4SolR, "tosolr", causeException)
        tstDist = SolRDist("insert", xml_file=mockXml)
        assert tstDist._add() == (
            False, f"Could not process the file {mockXml}: Test Exception"
        )


@pytest.mark.dist
def testDistSolR_AddUpdateParentRaisesException(
    mockXml, monkeypatch, fake_index
):
    """Do not index a child when its parent update raises."""
    child_doc = {
        "id": "no-met-dev-250ba38f-1081-4669-a429-f378c569db32",
        "metadata_identifier": "no.met.dev:250ba38f-1081-4669-a429-f378c569db32",
        "related_dataset": "no.met.dev:350ba38f-1081-4669-a429-f378c569db32",
        "related_dataset_id": "no-met-dev-350ba38f-1081-4669-a429-f378c569db32",
    }
    monkeypatch.setattr("dmci.distributors.solr_dist.MMD4SolR", MockMMD4SolR)
    monkeypatch.setattr(
        MockMMD4SolR, "tosolr", lambda *args, **kwargs: dict(child_doc)
    )
    fake_index.update_parent.side_effect = causeException
    tstDist = SolRDist("insert", xml_file=mockXml)

    assert tstDist._add() == (
        False, "Failed to update parent in SolR.Reason: Test Exception"
    )
    fake_index.update_parent.assert_called_once_with(
        child_doc["related_dataset_id"], fail_on_missing=True
    )
    fake_index.index_record.assert_not_called()


@pytest.mark.dist
def testDistSolR_AddDocExists(mockXml, monkeypatch, solr_ping_ok):
    """ Test that an the _add function fails correctly when the
    dataset already exists.
    """
    with monkeypatch.context() as mp:
        mp.setattr("dmci.distributors.solr_dist.IndexMMD.get_dataset",
                   lambda *a, **k: {"doc": "test"})
        mp.setattr("dmci.distributors.solr_dist.MMD4SolR.check_mmd",
                   lambda *a, **k: None)
        mp.setattr("dmci.distributors.solr_dist.MMD4SolR.tosolr",
                   lambda *a, **k: {
                       'id': 'no-met-dev-250ba38f-1081-4669-a429-f378c569db32',
                       'metadata_identifier': 'no.met.dev:250ba38f-1081-4669-a429-f378c569db32',
                   })
        tstDist = SolRDist("insert", xml_file=mockXml)
        assert tstDist._add() == (
            False,
            "Document already exists in index, no.met.dev:250ba38f-1081-4669-a429-f378c569db32"
        )


@pytest.mark.dist
def testDistSolR_Delete(monkeypatch, mockXml, fake_index):
    """Test the SolRDist class delete via distributor.run()"""
    md_uuid = uuid.UUID("250ba38f-1081-4669-a429-f378c569db32")

    assert SolRDist("delete").run() == (False, "The run job is invalid")
    assert SolRDist("delete", xml_file=mockXml).run() == (False, "The run job is invalid")

    worker = SimpleNamespace(namespace="")
    assert SolRDist("delete", metadata_uuid=md_uuid, worker=worker).is_valid()
    with pytest.raises(ValueError, match="Namespace cannot be empty"):
        SolRDist("delete", metadata_uuid=md_uuid, worker=worker).run()
    fake_index.delete.assert_not_called()

    worker.namespace = "no.test"
    for should_commit in (False, True):
        fake_index.delete.reset_mock()
        tstDist = SolRDist("delete", metadata_uuid=md_uuid, worker=worker)
        tstDist._conf.commit_on_delete = should_commit
        assert tstDist.run() == (True, "deleted")
        fake_index.delete.assert_called_once_with(
            "no.test:250ba38f-1081-4669-a429-f378c569db32",
            commit=should_commit,
        )

    fake_index.delete.return_value = (False, "not found")
    assert SolRDist("delete", metadata_uuid=md_uuid, worker=worker).run() == (
        False, "not found"
    )
