"""Tests for connect()/attach() config handling and cleanup on attachment failure.

All tests here are deterministic (no network) except the one marked
``network``, which is deselected by default (see pyproject addopts) and can be
run explicitly with ``pytest -m network``.
"""
from pathlib import Path

import duckdb
import pytest

import datapond
from datapond import connection


@pytest.fixture
def tiny_db(tmp_path):
    """A real local DuckDB file with one table."""
    path = tmp_path / "tiny.duckdb"
    con = duckdb.connect(str(path))
    con.execute("CREATE TABLE records (value INTEGER)")
    con.execute("INSERT INTO records VALUES (42)")
    con.close()
    return path


@pytest.fixture
def local_registry(tmp_path, monkeypatch):
    """Point the registry at a fake entry and local storage at tmp_path."""
    monkeypatch.setattr(
        connection,
        "get_database",
        lambda db_id: {"name": db_id, "size_gb": 0.0, "attach_url": "https://invalid.invalid/x.duckdb"},
    )
    monkeypatch.setattr(Path, "home", classmethod(lambda cls: tmp_path))
    return tmp_path


@pytest.fixture
def created_connections(monkeypatch):
    """Record every connection duckdb.connect() hands out inside the module."""
    real_connect = duckdb.connect
    created = []

    def spy(*args, **kwargs):
        con = real_connect(*args, **kwargs)
        created.append(con)
        return con

    monkeypatch.setattr(connection.duckdb, "connect", spy)
    return created


def _is_closed(con):
    try:
        con.execute("SELECT 1")
    except duckdb.Error:
        return True
    return False


def test_config_applied_before_attach(tiny_db, local_registry, monkeypatch):
    """Settings in config are active on the connection the databases attach to."""
    datapond_dir = local_registry / ".datapond"
    datapond_dir.mkdir()
    tiny_db.rename(datapond_dir / "tiny.duckdb")

    con = datapond.connect(
        "tiny", local=True, quiet=True,
        config={"threads": 1, "memory_limit": "256MiB"},
    )
    try:
        assert con.execute("SELECT current_setting('threads')").fetchone()[0] == 1
        limit = con.execute("SELECT current_setting('memory_limit')").fetchone()[0]
        assert limit == "256.0 MiB"
        # The attach itself happened and the single id became the default catalog.
        assert con.execute("SELECT value FROM records").fetchone()[0] == 42
    finally:
        con.close()


def test_default_config_unchanged(tiny_db, local_registry):
    """Omitting config preserves the previous behavior (no settings forced)."""
    datapond_dir = local_registry / ".datapond"
    datapond_dir.mkdir()
    tiny_db.rename(datapond_dir / "tiny.duckdb")

    con = datapond.connect("tiny", local=True, quiet=True)
    try:
        assert con.execute("SELECT value FROM records").fetchone()[0] == 42
    finally:
        con.close()


def test_config_rejects_non_dict(local_registry):
    with pytest.raises(TypeError, match="config must be a dict"):
        datapond.connect("tiny", local=True, quiet=True, config=["threads=1"])


def test_invalid_config_key_fails_before_any_attach(local_registry, created_connections):
    """An unknown DuckDB option fails at connection creation; nothing leaks."""
    with pytest.raises(duckdb.Error):
        datapond.connect("tiny", local=True, quiet=True,
                         config={"no_such_datapond_option": "1"})
    # duckdb.connect itself raised, so no connection object was ever created.
    assert created_connections == []


def test_missing_local_file_closes_connection(local_registry, created_connections):
    """A missing local file raises and leaves no open connection behind."""
    with pytest.raises(FileNotFoundError):
        datapond.connect("tiny", local=True, quiet=True, config={"threads": 1})
    assert len(created_connections) == 1
    assert _is_closed(created_connections[0])


def test_failed_attach_closes_connection(tmp_path, local_registry, created_connections):
    """A file that is not a DuckDB database fails ATTACH; the connection is closed."""
    datapond_dir = local_registry / ".datapond"
    datapond_dir.mkdir()
    (datapond_dir / "tiny.duckdb").write_bytes(b"this is not a duckdb file")

    with pytest.raises(duckdb.Error):
        datapond.connect("tiny", local=True, quiet=True)
    assert len(created_connections) == 1
    assert _is_closed(created_connections[0])


def test_partial_multi_attach_closes_connection(tiny_db, local_registry, created_connections):
    """If the second of two attaches fails, the first attach is not leaked."""
    datapond_dir = local_registry / ".datapond"
    datapond_dir.mkdir()
    tiny_db.rename(datapond_dir / "good.duckdb")
    (datapond_dir / "bad.duckdb").write_bytes(b"corrupt")

    with pytest.raises(duckdb.Error):
        datapond.connect(["good", "bad"], local=True, quiet=True)
    assert len(created_connections) == 1
    assert _is_closed(created_connections[0])


def test_nonquiet_connect_table_count(tiny_db, local_registry, capsys):
    """The non-quiet path's table count runs under the installed duckdb.

    Regression test for duckdb 2.x, which removed fetchone() from relations:
    released 0.1.7's ``con.sql(...).fetchone()`` raised AttributeError here,
    so a fresh install with duckdb>=2.0 crashed in connect().
    """
    datapond_dir = local_registry / ".datapond"
    datapond_dir.mkdir()
    tiny_db.rename(datapond_dir / "tiny.duckdb")

    con = datapond.connect("tiny", local=True)
    try:
        out = capsys.readouterr().out
        assert "Connected. 1 tables available." in out
    finally:
        con.close()


def test_describe_paths_under_installed_duckdb(tiny_db, monkeypatch, capsys):
    """describe()'s database/table/search paths work on the installed duckdb
    (they use connection-level fetchone/fetchall, kept in duckdb 2.x)."""
    import importlib

    describe_mod = importlib.import_module("datapond.describe")

    base = duckdb.connect(str(tiny_db))
    base.execute(
        "CREATE TABLE _metadata AS SELECT 'records' AS table_name, "
        "1 AS row_count, 'tiny fixture' AS description"
    )
    base.execute(
        "CREATE TABLE _columns AS SELECT 'records' AS table_name, "
        "'value' AS column_name, 'INTEGER' AS data_type, "
        "0.0 AS null_pct, '42' AS example_value, NULL AS join_hint"
    )
    base.close()

    def fake_connect(db_id, quiet=True, **kwargs):
        return duckdb.connect(str(tiny_db), read_only=True)

    monkeypatch.setattr(describe_mod, "connect", fake_connect)

    datapond.describe("tiny")
    assert "records" in capsys.readouterr().out
    datapond.describe("tiny", table="records")
    assert "value" in capsys.readouterr().out
    datapond.describe("tiny", search="val")
    assert "records" in capsys.readouterr().out


@pytest.mark.network
def test_remote_attach_with_config_one_row():
    """Bounded integration test: attach the smallest registered artifact
    (fjc-judges, ~3.5 MB) with a config argument and run a one-row query."""
    con = datapond.connect("fjc-judges", quiet=True,
                           config={"threads": 1, "memory_limit": "256MiB"})
    try:
        assert con.execute("SELECT current_setting('threads')").fetchone()[0] == 1
        table = con.execute(
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema = 'main' "
            "AND table_name NOT IN ('_metadata', '_columns') "
            "ORDER BY table_name LIMIT 1"
        ).fetchone()[0]
        row = con.execute(f'SELECT * FROM "{table}" LIMIT 1').fetchone()
        assert row is not None
    finally:
        con.close()
