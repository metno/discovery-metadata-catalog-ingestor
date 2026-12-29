"""
DMCI : SolR Distributor Integration Test
========================================

Runs the parent/child life cycle against a real Solr core. Skipped
unless DMCI_SOLR_TEST_URL is set, e.g. to the core started by
./run_solr_local.sh (http://127.0.0.1:8983/solr/adc).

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
import os
import uuid
from collections.abc import Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import NamedTuple
from unittest.mock import Mock

import pysolr
import pytest
from solrindexer.tools import get_dataset, to_solr_id

from dmci import CONFIG
from dmci.distributors import SolRDist

SOLR_URL = os.environ.get("DMCI_SOLR_TEST_URL")
NAMESPACE = "test.no"
FIXTURE_CHILD_UUID = "a1ddaf0f-cae0-4a15-9b37-3468e9cb1a2b"
FIXTURE_PARENT_UUID = "64db6102-14ce-41e9-b93b-61dbb2cb8b4e"

pytestmark = [
    pytest.mark.dist,
    pytest.mark.skipif(not SOLR_URL, reason="DMCI_SOLR_TEST_URL is not set"),
]


class Record(NamedTuple):
    """An MMD file and its identifiers."""

    xml: Path
    uuid: uuid.UUID
    solr_id: str


class Records(NamedTuple):
    """The parent/child pair and a client to inspect the core."""

    parent: Record
    child: Record
    client: pysolr.Solr


@pytest.fixture
def records(
    filesDir: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Iterator[Records]:
    """Copy the fixture pair with fresh UUIDs; delete both afterwards."""
    monkeypatch.setattr(CONFIG, "solr_service_url", SOLR_URL)
    monkeypatch.setattr(CONFIG, "fail_on_missing_parent", True)
    monkeypatch.setattr(CONFIG, "commit_on_delete", False)
    dataset = SimpleNamespace(attributes={"featureType": "timeSeries"})
    monkeypatch.setattr("solrindexer.tools.open_url", Mock(return_value=dataset))

    new_uuids = {FIXTURE_CHILD_UUID: uuid.uuid4(), FIXTURE_PARENT_UUID: uuid.uuid4()}
    pair = []
    for name, old_uuid in (
        ("aqua-modis-parent.xml", FIXTURE_PARENT_UUID),
        ("passing.xml", FIXTURE_CHILD_UUID),
    ):
        text = (Path(filesDir) / "api" / name).read_text(encoding="utf-8")
        assert old_uuid in text
        for old, new in new_uuids.items():
            text = text.replace(old, str(new))
        xml = tmp_path / name
        xml.write_text(text, encoding="utf-8")
        new_uuid = new_uuids[old_uuid]
        pair.append(Record(xml, new_uuid, to_solr_id(f"{NAMESPACE}:{new_uuid}")))

    client = pysolr.Solr(SOLR_URL, always_commit=True, timeout=30)
    yield Records(pair[0], pair[1], client)
    client.delete(id=[record.solr_id for record in pair])


def stored(client: pysolr.Solr, solr_id: str) -> dict | None:
    """Return the stored document, using real-time get."""
    result = get_dataset(solr_id, solr_client=client)
    assert result is not None, f"Real-time get failed for {solr_id}"
    return result["doc"]


def test_parent_child_lifecycle(records: Records) -> None:
    """Insert, update and delete a parent/child pair in a real core."""
    parent, child, client = records
    worker = SimpleNamespace(namespace=NAMESPACE)

    ok, msg = SolRDist("insert", xml_file=child.xml).run()
    assert not ok
    assert parent.solr_id in msg
    assert stored(client, child.solr_id) is None

    ok, msg = SolRDist("insert", xml_file=parent.xml).run()
    assert ok, msg
    ok, msg = SolRDist("insert", xml_file=child.xml).run()
    assert ok, msg

    parent_doc = stored(client, parent.solr_id)
    assert parent_doc is not None
    assert parent_doc["isParent"] is True
    child_doc = stored(client, child.solr_id)
    assert child_doc is not None
    assert child_doc["isChild"] is True
    assert child_doc["related_dataset_id"] == [parent.solr_id]
    assert child_doc["feature_type"] == "timeSeries"

    ok, msg = SolRDist("insert", xml_file=child.xml).run()
    assert not ok
    assert "already exists" in msg
    ok, msg = SolRDist("update", xml_file=child.xml).run()
    assert ok, msg

    for record in (child, parent):
        ok, msg = SolRDist("delete", metadata_uuid=record.uuid, worker=worker).run()
        assert ok, msg
        assert stored(client, record.solr_id) is None
