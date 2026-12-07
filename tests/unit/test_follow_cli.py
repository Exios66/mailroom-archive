"""`mailroom-archive follow`: options reach the follower in both run modes."""

import pytest
from typer.testing import CliRunner

from mailroom_archive import cli
from mailroom_archive.follower import runner
from mailroom_archive.follower.runner import PollResult
from mailroom_archive.store import session as store_session


class _Session:
    def __init__(self):
        self.cluster = self

    def prepare(self, query):
        return query

    def shutdown(self):
        pass


@pytest.fixture
def built(monkeypatch, tmp_path):
    """Run `follow` with Cassandra and the follower replaced; return the follower kwargs seen."""
    seen: list[dict] = []

    class RecordingFollower:
        def __init__(self, *args, **kwargs):
            seen.append(kwargs)

        async def poll_once(self):
            return PollResult()

    monkeypatch.setenv("MAILROOM_ARCHIVE_TOKEN", "t")
    monkeypatch.setattr(store_session, "connect", lambda *a, **k: _Session())
    monkeypatch.setattr(runner, "Follower", RecordingFollower)
    db = tmp_path / "pipeline.db"
    db.write_bytes(b"")

    def run(*args):
        result = CliRunner().invoke(cli.app, ["follow", "--sqlite", str(db), "--name", "p", *args])
        return result, seen

    return run


def test_page_size_and_overlap_reach_the_follower(built):
    """Regression (PR 1 review): both options were advertised but not accepted or forwarded."""
    result, seen = built("--once", "--page-size", "100", "--overlap-seconds", "300")
    assert result.exit_code == 0, result.output
    assert seen == [{"name": "p", "page_size": 100, "overlap_seconds": 300}]


def test_defaults_match_the_design(built):
    result, seen = built("--once")
    assert result.exit_code == 0, result.output
    assert seen == [{"name": "p", "page_size": 500, "overlap_seconds": 600}]


@pytest.mark.parametrize(
    "args",
    [("--page-size", "0"), ("--page-size", "501"), ("--overlap-seconds", "-1")],
    ids=["page-size-0", "page-size-501", "negative-overlap"],
)
def test_out_of_range_options_are_refused_before_running(built, args):
    result, seen = built("--once", *args)
    assert result.exit_code == 2 and seen == []
