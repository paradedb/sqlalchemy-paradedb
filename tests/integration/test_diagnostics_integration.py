"""Integration tests for ParadeDB diagnostics helpers."""

from __future__ import annotations

from datetime import datetime

import pytest
from sqlalchemy import column, select, table, text
from sqlalchemy.engine import Engine

from paradedb.sqlalchemy.diagnostics import (
    paradedb_index_created_at,
    paradedb_index_segments,
    paradedb_explain,
    paradedb_indexes,
    paradedb_vector_config,
    paradedb_vector_estimator_info,
    paradedb_vector_info,
    paradedb_verify_all_indexes,
    paradedb_verify_index,
)

pytestmark = pytest.mark.integration

# The index set up in conftest.py that these tests rely on.
_INDEX_NAME = "products_search_idx"


def test_explain_uses_current_connection_and_expanding_parameters(engine: Engine) -> None:
    items = table("plan_items", column("name"))
    stmt = select(items).where(items.c.name.in_(["O'Brien", "50%"]))
    with engine.begin() as conn:
        conn.execute(text("CREATE TEMP TABLE plan_items (name text) ON COMMIT DROP"))
        plan = paradedb_explain(conn, stmt)
    assert "plan_items" in plan
    assert "O''Brien" in plan
    assert "50%" in plan


# ---------------------------------------------------------------------------
# paradedb_indexes
# ---------------------------------------------------------------------------


def test_paradedb_indexes_includes_products_index(engine: Engine) -> None:
    rows = paradedb_indexes(engine)
    names = [row["indexname"] for row in rows]
    assert _INDEX_NAME in names, f"Expected {_INDEX_NAME!r} in {names}"


def test_paradedb_index_created_at(engine: Engine) -> None:
    created_at = paradedb_index_created_at(engine, _INDEX_NAME)
    assert isinstance(created_at, datetime)
    assert created_at.tzinfo is not None


# ---------------------------------------------------------------------------
# paradedb_index_segments
# ---------------------------------------------------------------------------


def test_paradedb_index_segments_has_expected_keys(engine: Engine) -> None:
    rows = paradedb_index_segments(engine, _INDEX_NAME)
    assert len(rows) > 0, "Expected at least one segment"
    first = rows[0]
    assert "segment_idx" in first, f"Missing 'segment_idx' in {first}"
    assert "segment_id" in first, f"Missing 'segment_id' in {first}"


def test_paradedb_index_segments_invalid_index_raises(engine: Engine) -> None:
    with pytest.raises(Exception, match="does not exist|invalid|regclass"):
        paradedb_index_segments(engine, "nonexistent_index_xyz")


# ---------------------------------------------------------------------------
# paradedb_verify_index
# ---------------------------------------------------------------------------


def test_paradedb_verify_index_has_expected_keys(engine: Engine) -> None:
    rows = paradedb_verify_index(engine, _INDEX_NAME)
    assert len(rows) > 0, "Expected at least one verification result"
    first = rows[0]
    assert "check_name" in first, f"Missing 'check_name' in {first}"
    assert "passed" in first, f"Missing 'passed' in {first}"
    assert "details" in first, f"Missing 'details' in {first}"


def test_paradedb_verify_index_all_checks_pass(engine: Engine) -> None:
    rows = paradedb_verify_index(engine, _INDEX_NAME)
    failures = [r for r in rows if not r["passed"]]
    assert not failures, f"Verification failures: {failures}"


def test_paradedb_verify_index_with_sample_rate(engine: Engine) -> None:
    rows = paradedb_verify_index(engine, _INDEX_NAME, sample_rate=0.5)
    assert isinstance(rows, list)
    assert len(rows) > 0


def test_paradedb_verify_index_with_heapallindexed(engine: Engine) -> None:
    rows = paradedb_verify_index(engine, _INDEX_NAME, heapallindexed=True)
    assert isinstance(rows, list)
    assert len(rows) > 0


def test_paradedb_verify_index_invalid_index_raises(engine: Engine) -> None:
    with pytest.raises(Exception, match="does not exist|invalid|regclass"):
        paradedb_verify_index(engine, "nonexistent_index_xyz")


# ---------------------------------------------------------------------------
# paradedb_verify_all_indexes
# ---------------------------------------------------------------------------


def test_paradedb_verify_all_indexes_has_expected_keys(engine: Engine) -> None:
    rows = paradedb_verify_all_indexes(engine)
    assert len(rows) > 0, "Expected at least one result"
    first = rows[0]
    assert "check_name" in first
    assert "passed" in first


def test_paradedb_verify_all_indexes_filtered_by_index_pattern(engine: Engine) -> None:
    rows = paradedb_verify_all_indexes(engine, index_pattern=_INDEX_NAME)
    assert rows
    assert all(r["indexname"] == _INDEX_NAME for r in rows)
    assert all(r["passed"] for r in rows), f"Unexpected failures: {rows}"


def test_paradedb_verify_all_indexes_no_match_pattern_returns_empty(
    engine: Engine,
) -> None:
    rows = paradedb_verify_all_indexes(engine, index_pattern="zzz_no_such_index_zzz")
    assert rows == []


def test_paradedb_verify_all_indexes_with_schema_pattern(engine: Engine) -> None:
    rows = paradedb_verify_all_indexes(engine, schema_pattern="public", sample_rate=0.5)
    assert any(row["indexname"] == _INDEX_NAME for row in rows)
    assert paradedb_verify_all_indexes(engine, schema_pattern="zzz_no_such_schema_zzz") == []


def test_quantized_vector_diagnostics(engine: Engine):
    with engine.begin() as conn:
        conn.execute(
            text("""
            CREATE TABLE estimator_items (id integer PRIMARY KEY, embedding pdb.vector(64));
            INSERT INTO estimator_items
            SELECT i, (SELECT json_agg(sin(i * n))::text FROM generate_series(1,64) AS n)::pdb.vector
            FROM generate_series(1,1500) AS i;
            CREATE INDEX estimator_idx ON estimator_items USING paradedb (id, embedding pdb.vector_l2_ops)
            WITH (quantization='[1]');
        """)
        )
    try:
        (config,) = paradedb_vector_config(engine, "estimator_idx", "embedding")
        segments = paradedb_vector_info(engine, "estimator_idx", "embedding")
        assert config["quantized"]
        assert segments
        assert all(row["vector_field"] == "embedding" and row["quantized"] == config["quantized"] for row in segments)

        rows = paradedb_vector_estimator_info(engine, "estimator_idx", "embedding", [[1.0] * 64])
        assert rows[0]["query_source"] == "provided"
        assert rows[0]["query_count"] == 1
        assert rows[0]["sample_rows"] > 0
    finally:
        with engine.begin() as conn:
            conn.execute(text("DROP TABLE estimator_items"))
