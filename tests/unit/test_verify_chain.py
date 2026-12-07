import hashlib
import json

import pytest
from factories import stored

from mailroom_archive.blobs import FsBlobStore
from mailroom_archive.verify import verify_events


def chain(n, spill_seq=None, blobs=None):
    evs, prev = [], b""
    for seq in range(1, n + 1):
        e = stored(doc_id="d", seq=seq, payload={"x": seq, "note": "Générale"}, prev_hash=prev)
        if seq == spill_seq:
            info = blobs.put(e.payload)
            e = e.model_copy(update={"payload": b"", "payload_ref": "payload/" + info.sha256.hex()})
        evs.append(e)
        prev = e.event_hash
    return evs


def setattr_copy(evs, i, **changes):
    evs[i] = evs[i].model_copy(update=changes)


def blob_path(root, payload_ref):
    h = payload_ref.split("/")[1]
    return root / h[:2] / h[2:4] / h


def test_clean_chain_passes():
    rep = verify_events("d", chain(5), None)
    assert rep.ok and rep.events == 5
    assert {c.name for c in rep.checks} == {
        "seq_contiguous",
        "prev_link",
        "payload_hash",
        "event_hash",
        "payload_available",
        "upstream_hash",
    }
    assert all(c.ok for c in rep.checks)


def test_empty_timeline_is_not_ok():
    rep = verify_events("d", [], None)
    assert not rep.ok and rep.events == 0


@pytest.mark.parametrize(
    "tamper,check",
    [
        (lambda evs: evs.pop(2), "seq_contiguous"),
        (lambda evs: setattr_copy(evs, 3, payload=b'{"x":2}'), "payload_hash"),
        (lambda evs: setattr_copy(evs, 3, kind="annotation", actor="someone-else"), "event_hash"),
        (lambda evs: setattr_copy(evs, 4, prev_hash=b"\x00" * 32), "prev_link"),
    ],
)
def test_tamper_detected(tamper, check):
    evs = chain(5)
    tamper(evs)
    rep = verify_events("d", evs, None)
    assert not rep.ok and any(c.name == check and not c.ok for c in rep.checks)


def test_failure_names_the_seq():
    evs = chain(5)
    setattr_copy(evs, 3, payload=b'{"x":2}')
    bad = [c for c in verify_events("d", evs, None).checks if not c.ok]
    assert [(c.name, c.seq) for c in bad] == [("payload_hash", 4)]


def test_spilled_payload_checked_against_blob(tmp_path):
    blobs = FsBlobStore(tmp_path)
    evs = chain(3, spill_seq=2, blobs=blobs)
    assert verify_events("d", evs, blobs).ok
    blob_path(tmp_path, evs[1].payload_ref).unlink()
    rep = verify_events("d", evs, blobs)
    assert not rep.ok and any(c.name == "payload_available" and c.seq == 2 and not c.ok for c in rep.checks)


def test_report_is_json_serializable():
    assert '"ok":true' in verify_events("d", chain(2), None).model_dump_json()


UPSTREAM_FIELDS = (
    "hash_version",
    "prev_hash",
    "doc_id",
    "entry_id",
    "matter_id",
    "actor",
    "timestamp",
    "event",
    "detail",
)


def upstream_row(entry_id, prev, detail, event="classified"):
    row = {
        "entry_id": entry_id,
        "doc_id": "d",
        "matter_id": "m-1",
        "event": event,
        "actor": "sorter",
        "timestamp": "2026-11-20T12:00:00.000001+00:00",
        "detail": detail,
        "seq": 1,
        "prev_hash": prev,
    }
    # The pipeline's hash version 2, written out with the standard library alone so the
    # test does not share code with the archive: SHA-256 over json.dumps(sort_keys=True).
    signed = {k: row.get(k, 2) for k in UPSTREAM_FIELDS}
    row["entry_hash"] = hashlib.sha256(json.dumps(signed, sort_keys=True).encode()).hexdigest()
    return row


def audit_chain(rows):
    evs, prev = [], b""
    for seq, row in enumerate(rows, 1):
        e = stored(doc_id="d", seq=seq, kind="audit_row", payload=row, prev_hash=prev)
        evs.append(e)
        prev = e.event_hash
    return evs


def two_upstream_rows():
    first = upstream_row("e-1", "", {"doc_type": "contract", "confidence": 0.97})
    return [first, upstream_row("e-2", first["entry_hash"], {"fields": ["party", None], "n": 2})]


def test_upstream_rows_with_matching_entry_hash_pass():
    rep = verify_events("d", audit_chain(two_upstream_rows()), None)
    assert rep.ok and any(c.name == "upstream_hash" and c.ok for c in rep.checks)


def test_upstream_row_whose_content_no_longer_matches_its_entry_hash_fails():
    # Regression: an upstream row changed after the pipeline hashed it was archived and
    # verified ok, because only the archive's own chain was checked.
    rows = two_upstream_rows()
    rows[1]["detail"]["n"] = 3
    bad = [c for c in verify_events("d", audit_chain(rows), None).checks if not c.ok]
    assert [(c.name, c.seq) for c in bad] == [("upstream_hash", 2)]


def test_rows_the_pipeline_did_not_hash_with_version_2_are_not_checked():
    legacy = {**two_upstream_rows()[0], "legacy": True, "entry_hash": "00" * 32}
    other_version = {**two_upstream_rows()[0], "hash_version": 1, "entry_hash": "00" * 32}
    no_hash = {k: v for k, v in two_upstream_rows()[0].items() if k != "entry_hash"}
    assert verify_events("d", audit_chain([legacy, other_version, no_hash]), None).ok


def test_audit_row_whose_payload_is_not_json_fails_without_raising():
    # Review finding: a stored audit_row payload that is not JSON (its digest still
    # matching) made verify raise instead of reporting the row.
    evs = audit_chain(two_upstream_rows())
    evs[1] = stored(doc_id="d", seq=2, kind="audit_row", payload=None, prev_hash=evs[0].event_hash)
    body = b'{"entry_hash": "ab'
    evs[1] = evs[1].model_copy(update={"payload": body, "payload_sha256": hashlib.sha256(body).digest()})
    bad = [c for c in verify_events("d", evs, None).checks if not c.ok]
    assert ("upstream_hash", 2) in [(c.name, c.seq) for c in bad]
