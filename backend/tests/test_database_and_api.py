import asyncio
import sys
from pathlib import Path

import pytest
from fastapi import HTTPException

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import database
import main


def test_database_escapes_like_wildcards(tmp_path, monkeypatch):
    db_file = tmp_path / "test_typeahead.db"
    monkeypatch.setattr(database, "DB_PATH", db_file)
    if hasattr(database._local, "conn"):
        database._local.conn.close()
        delattr(database._local, "conn")

    try:
        database.init_db()
        database.bulk_increment({"100% legit": 5, "alpha": 10, "a_b": 3})

        assert [r["query"] for r in database.get_suggestions_basic("100%")] == ["100% legit"]
        assert [r["query"] for r in database.get_suggestions_basic("a_")] == ["a_b"]
        assert len(database.get_suggestions_trending("%")) == 0
    finally:
        if hasattr(database._local, "conn"):
            database._local.conn.close()
            delattr(database._local, "conn")
        main.batch_writer.stop()


def test_suggest_supports_basic_mode_and_rejects_invalid_mode(tmp_path, monkeypatch):
    db_file = tmp_path / "test_api.db"
    monkeypatch.setattr(database, "DB_PATH", db_file)
    if hasattr(database._local, "conn"):
        database._local.conn.close()
        delattr(database._local, "conn")

    try:
        database.init_db()
        database.bulk_increment({"binary search": 7})
        main.cache.invalidate_for_query("basic:binary search")

        res = asyncio.run(main.suggest(q="binary", mode="basic"))
        assert res["suggestions"] == [{"query": "binary search", "count": 7}]

        with pytest.raises(HTTPException) as exc:
            asyncio.run(main.suggest(q="binary", mode="invalid"))
        assert exc.value.status_code == 400

        with pytest.raises(HTTPException) as exc2:
            asyncio.run(main.search(main.SearchBody(query="x" * 201)))
        assert exc2.value.status_code == 400

        with pytest.raises(HTTPException) as exc3:
            asyncio.run(main.cache_debug(prefix="bin", mode="invalid"))
        assert exc3.value.status_code == 400

        database.bulk_increment({"": 5, "skip-zero": 0})
        assert len(database.get_trending_global(limit=0)) >= 1
    finally:
        if hasattr(database._local, "conn"):
            database._local.conn.close()
            delattr(database._local, "conn")
        main.batch_writer.stop()


def test_healthz_and_prefix_length_guard():
    import asyncio, pytest
    from fastapi import HTTPException
    import main
    h = asyncio.run(main.healthz())
    assert h["status"] == "ok" and h["nodes"] == 3
    with pytest.raises(HTTPException) as ei:
        asyncio.run(main.suggest(q="x" * 101, mode="basic"))
    assert ei.value.status_code == 400


def test_bulk_increment_ignores_nonpositive_deltas(tmp_path):
    import database
    database.bulk_increment({"safe_test_key": 0, "  ": 5, "neg_key": -2})
    assert database.get_suggestions_basic("safe_test_key") == []
