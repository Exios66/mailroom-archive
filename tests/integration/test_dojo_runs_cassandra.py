"""The dojo run follower against Cassandra: an imported run reads back as the record's chains."""

import pytest
from dojo_record import DOC_A, sealed_run, stored_lines
from mailroom_record.hashing import canonical_json
from mailroom_record.seal import list_seals

from mailroom_archive.dojo.chain import check_run
from mailroom_archive.dojo.follower import DojoRunFollower
from mailroom_archive.dojo.store import BATCH_ROWS, DojoRunStore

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
