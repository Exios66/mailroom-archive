"""The dojo run follower against Cassandra: an imported run reads back as the record's chains."""

from dataclasses import replace
from uuid import uuid4

import pytest
from dojo_record import DOC_A, sealed_run, stored_lines
from mailroom_record.hashing import canonical_json
from mailroom_record.seal import list_seals

from mailroom_archive.dojo.chain import check_imported, check_run
from mailroom_archive.dojo.follower import DojoRunFollower
from mailroom_archive.dojo.store import ABSENT, BATCH_ROWS, DocRow, DojoRunStore, RunRow

pytestmark = pytest.mark.integration


@pytest.fixture
def dojo_store(ks_session, ks):
    return DojoRunStore(ks_session, ks)


async def test_an_imported_run_reads_back_byte_for_byte(tmp_path, dojo_store):
    rec = sealed_run(tmp_path / "rec", run_id="it-parity", sizes={DOC_A: BATCH_ROWS + 7, "b" * 64: 2})
    [out] = await DojoRunFollower(dojo_store, rec.root, enabled=True).sync_once()
    assert out.status == "imported"
    lines = stored_lines(rec)
    seal = list_seals(rec.log, "it-parity")[-1]
    for doc in seal.doc_heads:
        rows = await dojo_store.chain("it-parity", doc)
        assert [r.seq for r in rows] == sorted(s for d, s in lines if d == doc)
        for r in rows:
            raw = lines[(doc, r.seq)]
            assert r.stored == canonical_json(raw) and r.event_hash.hex() == raw["hash"]
    row = await dojo_store.get_run("it-parity")
    assert (row.status, row.seal_n, row.seal_hash.hex()) == ("imported", seal.n, seal.hash)
    assert (await check_run(dojo_store, "it-parity", seal.doc_heads, seal.event_count)).ok
    assert (await check_imported(dojo_store, "it-parity"))[1].ok


async def test_a_row_changed_in_cassandra_fails_the_readback(tmp_path, ks_session, ks, dojo_store):
    rec = sealed_run(tmp_path / "rec", run_id="it-tamper")
    await DojoRunFollower(dojo_store, rec.root, enabled=True).sync_once()
    ks_session.execute(
        f"UPDATE {ks}.dojo_run_events_by_doc SET node = 'extract' "
        "WHERE run_id = %s AND doc_id = %s AND seq = 1",
        ("it-tamper", DOC_A),
    )
    seal = list_seals(rec.log, "it-tamper")[-1]
    report = await check_run(dojo_store, "it-tamper", seal.doc_heads, seal.event_count)
    assert not report.ok and report.counts() == {"column_mismatch": 1}


async def test_run_rows_change_only_from_the_seal_hash_the_writer_read(dojo_store):
    """The claim behind one-run-per-id: Cassandra refuses a write from a stale read."""
    a, b = b"\x0a" * 32, b"\x0b" * 32
    waiting = RunRow(run_id="it-cas", status="waiting")
    assert await dojo_store.cas_run(waiting, ABSENT)
    assert not await dojo_store.cas_run(waiting, ABSENT)  # a row exists now
    claim_a = RunRow(run_id="it-cas", status="importing", seal_n=0, seal_hash=a)
    assert await dojo_store.cas_run(claim_a, None)  # from the row with no seal yet
    claim_b = RunRow(run_id="it-cas", status="importing", seal_n=0, seal_hash=b)
    assert not await dojo_store.cas_run(claim_b, None)  # stale: a claimed it first
    assert (await dojo_store.get_run("it-cas")).seal_hash == a
    token, later = uuid4(), uuid4()
    assert await dojo_store.cas_run(replace(claim_a, claim=token), a)
    assert await dojo_store.cas_run(replace(claim_a, claim=later), a)  # an overlapping import takes over
    assert not await dojo_store.cas_run(replace(claim_a, status="imported", claim=token), token)
    assert await dojo_store.cas_run(replace(claim_a, status="imported", claim=later), later)
    assert (await dojo_store.get_run("it-cas")).status == "imported"


async def test_a_document_head_never_moves_back(dojo_store):
    """Regression (review of PR 2): an import bounded by an older seal, finishing late,
    wrote its older heads over a newer import's."""
    newer = DocRow("it-heads", DOC_A, 7, b"\x07" * 32, 8)
    older = DocRow("it-heads", DOC_A, 3, b"\x03" * 32, 4)
    assert await dojo_store.put_doc(newer)
    assert not await dojo_store.put_doc(older)
    assert not await dojo_store.put_doc(newer)  # same head: nothing to write
    [row] = await dojo_store.docs("it-heads")
    assert (row.head_seq, row.head_hash) == (7, b"\x07" * 32)
    assert await dojo_store.put_doc(DocRow("it-heads", DOC_A, 9, b"\x09" * 32, 10))
