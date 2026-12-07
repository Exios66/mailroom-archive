"""The dojo run follower: the toggle, verify-before-import, the seal bound, and chain parity."""

import json
from dataclasses import replace
from uuid import uuid4

import pytest
from dojo_record import (
    DOC_A,
    DOC_B,
    DOC_C,
    ExplodingStore,
    FakeRunStore,
    append,
    record_store,
    sealed_run,
    stored_lines,
)
from mailroom_record import GENESIS, pack_run, prune_run, seal_run
from mailroom_record.hashing import canonical_json
from mailroom_record.models import event_hash
from mailroom_record.seal import list_seals

from mailroom_archive.dojo.chain import check_imported, check_rows, check_run
from mailroom_archive.dojo.follower import DojoRunFollower
from mailroom_archive.dojo.store import BATCH_ROWS, DocRow, RunRow
from mailroom_archive.store.session import StoreUnavailable


def follower(store, root):
    return DojoRunFollower(store, root, enabled=True)


def assert_parity(store, rec):
    """The archive holds exactly the record's lines up to the latest seal, byte for byte."""
    seal = list_seals(rec.log, rec.run_id)[-1]
    lines = stored_lines(rec)
    bound = {d: s for (d, s), raw in lines.items() if seal.doc_heads.get(d) == raw["hash"]}
    assert set(bound) == set(seal.doc_heads)
    expected = {k for k in lines if k[0] in bound and k[1] <= bound[k[0]]}
    imported = {
        (d, s): r for (run, d), rows in store.events.items() if run == rec.run_id for s, r in rows.items()
    }
    assert set(imported) == expected
    for key, row in imported.items():
        raw = lines[key]
        assert row.stored == canonical_json(raw)
        assert (row.prev_hash.hex(), row.event_hash.hex()) == (raw["prev_hash"], raw["hash"])


# --- the toggle ------------------------------------------------------------------------


async def test_off_reads_neither_the_record_store_nor_the_archive(tmp_path, monkeypatch):
    rec = sealed_run(tmp_path / "rec")

    def no_record_access(*a, **k):
        raise AssertionError("the record store was opened")

    for name in ("BlobStore", "EventLog", "verify_run", "list_seals"):
        monkeypatch.setattr(f"mailroom_archive.dojo.follower.{name}", no_record_access)
    out = await DojoRunFollower(ExplodingStore(), rec.root, enabled=False).sync_once()
    assert out == []


def test_on_without_a_record_root_is_refused():
    with pytest.raises(ValueError, match="RECORD_ROOT"):
        DojoRunFollower(FakeRunStore(), None, enabled=True)


# --- importing -------------------------------------------------------------------------


async def test_a_sealed_run_imports_and_its_chains_match_the_record(tmp_path):
    rec = sealed_run(tmp_path / "rec")
    store = FakeRunStore()
    [out] = await follower(store, rec.root).sync_once()
    assert (out.status, out.events) == ("imported", 5)
    assert_parity(store, rec)
    row = store.runs["r1"]
    assert (row.status, row.seal_n, row.seal_event_count, row.seal_documents) == ("imported", 0, 5, 2)
    assert row.imported_at is not None and row.header is not None
    seal = list_seals(rec.log, "r1")[-1]
    assert (await check_run(store, "r1", seal.doc_heads, seal.event_count)).ok


async def test_a_second_pass_at_the_same_seal_writes_nothing(tmp_path):
    rec = sealed_run(tmp_path / "rec")
    store = FakeRunStore()
    await follower(store, rec.root).sync_once()
    writes = store.writes
    [out] = await follower(store, rec.root).sync_once()
    assert out.status == "imported" and out.events == 0
    assert store.writes == writes


async def test_a_chain_longer_than_one_batch_is_written_in_batches(tmp_path):
    rec = sealed_run(tmp_path / "rec", sizes={DOC_A: BATCH_ROWS * 2 + 3})
    store = FakeRunStore()  # its put_events refuses more than BATCH_ROWS rows per call
    [out] = await follower(store, rec.root).sync_once()
    assert (out.status, out.events) == ("imported", BATCH_ROWS * 2 + 3)
    assert_parity(store, rec)


async def test_events_after_the_seal_wait_for_the_next_seal(tmp_path):
    rec = sealed_run(tmp_path / "rec")
    append(rec, DOC_A, 2, writer="w1")
    append(rec, DOC_C, 1, writer="w1")
    store = FakeRunStore()
    [out] = await follower(store, rec.root).sync_once()
    assert (out.status, out.events) == ("imported", 5)
    assert len(store.events[("r1", DOC_A)]) == 3 and ("r1", DOC_C) not in store.events

    seal_run(rec.log, "r1")
    [out] = await follower(store, rec.root).sync_once()
    assert out.status == "imported" and store.runs["r1"].seal_n == 1
    assert len(store.events[("r1", DOC_A)]) == 5 and len(store.events[("r1", DOC_C)]) == 1
    assert_parity(store, rec)


async def test_a_run_with_no_seal_waits_and_writes_no_events(tmp_path):
    rec = record_store(tmp_path / "rec")
    append(rec, DOC_A, 2)
    store = FakeRunStore()
    [out] = await follower(store, rec.root).sync_once()
    assert out.status == "waiting" and store.events == {}


# --- refusing ---------------------------------------------------------------------------


async def test_a_tampered_run_is_refused_and_nothing_is_imported(tmp_path):
    rec = sealed_run(tmp_path / "rec")
    seg = rec.log.segment_paths("r1")[0]
    seg.write_bytes(seg.read_bytes().replace(b'"tokens_in":11', b'"tokens_in":99', 1))
    store = FakeRunStore()
    [out] = await follower(store, rec.root).sync_once()
    assert out.status == "refused" and store.events == {}
    assert store.runs["r1"].problems.get("bad_hash", 0) >= 1


async def test_another_run_under_an_imported_id_is_refused_and_the_archive_kept(tmp_path):
    store = FakeRunStore()
    first = sealed_run(tmp_path / "one")
    await follower(store, first.root).sync_once()
    before = {k: dict(v) for k, v in store.events.items()}
    other = sealed_run(tmp_path / "two", sizes={DOC_A: 4})
    [out] = await follower(store, other.root).sync_once()
    assert out.status == "refused" and "differs" in out.detail
    assert store.events == before and store.runs["r1"].seal_hash == bytes.fromhex(
        list_seals(first.log, "r1")[-1].hash
    )


async def test_a_follower_racing_another_run_under_the_same_id_backs_off(tmp_path):
    """Regression (review of PR 2): the conflict check read the run row, then wrote it
    unconditionally, so two followers could interleave two different runs under one id."""
    store = FakeRunStore()
    first = sealed_run(tmp_path / "one")
    other = sealed_run(tmp_path / "two", sizes={DOC_A: 4})

    def other_claims_first(s):
        s.runs["r1"] = RunRow(run_id="r1", status="importing", seal_n=0, seal_hash=b"\x01" * 32)

    store.before_cas = other_claims_first  # lands between this follower's read and its claim
    [out] = await follower(store, first.root).sync_once()
    assert out.status == "busy" and store.events == {}
    assert store.runs["r1"].seal_hash == b"\x01" * 32
    [out] = await follower(store, other.root).sync_once()
    assert out.status == "refused" and store.events == {}


async def test_an_overlapping_import_of_the_same_run_takes_over_the_row(tmp_path):
    """Regression (review of PR 2): writes after the claim were conditioned on the seal hash
    alone, so two imports of one run could flip each other's state. Now the last claim owns
    the row: the earlier import's final write is refused and it reports busy."""
    rec = sealed_run(tmp_path / "rec")
    store = FakeRunStore()
    other = uuid4()

    def second_claims(s):  # another follower claims the same run just before our final write
        s.runs["r1"] = replace(s.runs["r1"], claim=other, status="importing")

    store.before_cas = lambda s: setattr(s, "before_cas", second_claims)  # skip our own claim
    [out] = await follower(store, rec.root).sync_once()
    assert out.status == "busy" and (store.runs["r1"].claim, store.runs["r1"].status) == (other, "importing")


async def test_a_conflicting_run_leaves_the_imported_row_as_it_was(tmp_path):
    store = FakeRunStore()
    await follower(store, sealed_run(tmp_path / "one").root).sync_once()
    before = store.runs["r1"]
    await follower(store, sealed_run(tmp_path / "two", sizes={DOC_A: 4}).root).sync_once()
    assert store.runs["r1"] == before


async def test_a_pruned_run_is_reported_not_imported(tmp_path):
    rec = sealed_run(tmp_path / "rec")
    pack_run(rec.root, "r1", tmp_path / "r1.tar.zst")
    prune_run(rec.root, "r1")
    store = FakeRunStore()
    [out] = await follower(store, rec.root).sync_once()
    assert out.status == "pruned" and store.events == {}


async def test_folders_that_are_not_runs_are_skipped(tmp_path):
    rec = sealed_run(tmp_path / "rec")
    (rec.root / "runs" / ".hidden").mkdir()
    (rec.root / "runs" / "no-header").mkdir()
    out = await follower(FakeRunStore(), rec.root).sync_once()
    assert [o.run_id for o in out] == ["r1"]


# --- outages and readback ------------------------------------------------------------------


async def test_an_outage_mid_import_is_finished_by_the_next_pass(tmp_path):
    rec = sealed_run(tmp_path / "rec")
    store = FakeRunStore()
    store.fail_events_after = 1
    with pytest.raises(StoreUnavailable):
        await follower(store, rec.root).sync_once()
    assert store.runs["r1"].status == "importing"
    store.fail_events_after = None
    [out] = await follower(store, rec.root).sync_once()
    assert out.status == "imported"
    assert_parity(store, rec)


async def test_a_row_the_archive_lost_is_a_mismatch_and_the_next_pass_repairs_it(tmp_path):
    rec = sealed_run(tmp_path / "rec")
    store = FakeRunStore()
    store.tamper = lambda r: None if (r.doc_id, r.seq) == (DOC_A, 1) else r
    [out] = await follower(store, rec.root).sync_once()
    assert out.status == "mismatch" and store.runs["r1"].problems == {"seq_gap": 1, "count": 1}
    store.tamper = None
    [out] = await follower(store, rec.root).sync_once()
    assert out.status == "imported" and store.runs["r1"].problems == {}


def relinked(row):
    """A self-consistent forgery: the line links to GENESIS and is re-hashed to match."""
    raw = json.loads(row.stored) | {"prev_hash": GENESIS}
    raw["hash"] = event_hash(raw)
    return replace(
        row, prev_hash=bytes(32), event_hash=bytes.fromhex(raw["hash"]), stored=canonical_json(raw)
    )


@pytest.mark.parametrize(
    ("change", "kind"),
    [
        (lambda r: replace(r, stored=r.stored.replace(b'"attempt":1', b'"attempt":0')), "bad_hash"),
        (lambda r: replace(r, stored=b" " + r.stored), "not_canonical"),
        (lambda r: replace(r, prev_hash=b"\x00" * 32), "column_mismatch"),
        (lambda r: replace(r, node="extract"), "column_mismatch"),
        (lambda r: replace(r, seq=r.seq + 5), "seq_gap"),
        (relinked, "broken_link"),
    ],
    ids=["stored-bytes", "not-canonical", "prev-column", "typed-column", "seq", "relinked"],
)
async def test_readback_names_each_way_a_row_can_differ_from_the_record(tmp_path, change, kind):
    rec = sealed_run(tmp_path / "rec")
    store = FakeRunStore()
    await follower(store, rec.root).sync_once()
    seal = list_seals(rec.log, "r1")[-1]
    rows = await store.chain("r1", DOC_A)
    rows[1] = change(rows[1])
    problems = check_rows("r1", DOC_A, rows, seal.doc_heads[DOC_A])
    assert kind in {p.kind for p in problems}
    assert check_rows("r1", DOC_A, await store.chain("r1", DOC_A), seal.doc_heads[DOC_A]) == []


async def test_readback_refuses_a_chain_that_stops_short_of_the_sealed_head(tmp_path):
    rec = sealed_run(tmp_path / "rec")
    store = FakeRunStore()
    await follower(store, rec.root).sync_once()
    seal = list_seals(rec.log, "r1")[-1]
    rows = (await store.chain("r1", DOC_B))[:-1]
    assert [p.kind for p in check_rows("r1", DOC_B, rows, seal.doc_heads[DOC_B])] == ["head_mismatch"]


# --- re-verifying from the archive alone (dojo verify) -------------------------------------


async def imported(tmp_path):
    rec = sealed_run(tmp_path / "rec")
    store = FakeRunStore()
    await follower(store, rec.root).sync_once()
    return store


async def test_an_untouched_import_re_verifies_from_the_archive_alone(tmp_path):
    store = await imported(tmp_path)
    row, report = await check_imported(store, "r1")
    assert row == store.runs["r1"]  # the row that was checked, for what the CLI prints
    assert report.ok and (report.documents, report.events) == (2, 5)
    assert await check_imported(store, "r2") is None


async def test_a_consistent_rewrite_of_rows_and_heads_is_caught_by_the_stored_seal(tmp_path):
    """Regression (review of PR 2): heads were read from dojo_run_docs, so rewriting the last
    event and its document row together passed. The heads now come from the stored seal."""
    store = await imported(tmp_path)
    rows = store.events[("r1", DOC_B)]
    last = max(rows)
    raw = json.loads(rows[last].stored) | {"node": "extract"}
    raw["hash"] = event_hash(raw)
    rows[last] = replace(
        rows[last], node="extract", event_hash=bytes.fromhex(raw["hash"]), stored=canonical_json(raw)
    )
    store.docs_["r1"][DOC_B] = DocRow("r1", DOC_B, last, bytes.fromhex(raw["hash"]), last + 1)
    _, report = await check_imported(store, "r1")
    assert not report.ok and {"head_mismatch", "doc_head"} <= set(report.counts())


async def test_a_stored_seal_that_no_longer_matches_the_run_row_is_caught(tmp_path):
    store = await imported(tmp_path)
    seal = json.loads(store.runs["r1"].seal) | {"event_count": 99}
    store.runs["r1"] = replace(store.runs["r1"], seal=canonical_json(seal))
    _, report = await check_imported(store, "r1")
    assert not report.ok and "seal" in report.counts()
    store.runs["r1"] = replace(store.runs["r1"], seal=b"{")
    assert (await check_imported(store, "r1"))[1].counts() == {"seal": 1}


async def test_null_hash_columns_are_reported_not_raised(tmp_path):
    """Regression (review of PR 2): a NULL event, prev or head hash raised AttributeError."""
    store = await imported(tmp_path)
    rows = store.events[("r1", DOC_A)]
    rows[1] = replace(rows[1], event_hash=None)
    rows[2] = replace(rows[2], prev_hash=None)
    store.docs_["r1"][DOC_B] = replace(store.docs_["r1"][DOC_B], head_hash=None)
    _, report = await check_imported(store, "r1")
    assert {"column_mismatch", "doc_head"} <= set(report.counts())
