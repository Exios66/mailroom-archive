"""The dojo commands honour the toggle before touching Cassandra or the record store."""

import sys

import pytest
from typer.testing import CliRunner

from mailroom_archive import cli
from mailroom_archive.store import session


@pytest.fixture
def no_cassandra(monkeypatch):
    def refuse(*a, **k):
        raise AssertionError("connected to Cassandra")

    monkeypatch.setattr(session, "connect", refuse)


@pytest.mark.parametrize("command", ["sync", "follow"])
def test_off_exits_zero_without_connecting(monkeypatch, no_cassandra, command):
    monkeypatch.delenv("MAILROOM_ARCHIVE_DOJO_RUNS_ENABLED", raising=False)
    result = CliRunner().invoke(cli.app, ["dojo", command])
    assert result.exit_code == 0 and "is off" in result.output


def test_on_without_a_record_root_is_a_usage_error(monkeypatch, no_cassandra):
    monkeypatch.setenv("MAILROOM_ARCHIVE_DOJO_RUNS_ENABLED", "true")
    monkeypatch.delenv("MAILROOM_ARCHIVE_DOJO_RECORD_ROOT", raising=False)
    result = CliRunner().invoke(cli.app, ["dojo", "sync"])
    assert result.exit_code == 2 and "RECORD_ROOT" in result.output


def test_on_without_the_record_package_says_which_extra(monkeypatch, no_cassandra, tmp_path):
    monkeypatch.setenv("MAILROOM_ARCHIVE_DOJO_RUNS_ENABLED", "true")
    monkeypatch.setenv("MAILROOM_ARCHIVE_DOJO_RECORD_ROOT", str(tmp_path))
    monkeypatch.setitem(sys.modules, "mailroom_record", None)  # makes the import fail
    result = CliRunner().invoke(cli.app, ["dojo", "sync"])
    assert result.exit_code == 2 and "mailroom-archive[dojo]" in result.output
