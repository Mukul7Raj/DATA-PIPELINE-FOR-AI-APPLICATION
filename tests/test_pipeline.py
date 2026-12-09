"""Tests covering extraction retries, validation/quarantine, and idempotent DB loads."""

from unittest.mock import MagicMock

import pytest
import requests
from sqlalchemy import select

from pipeline.extract import ExtractionError, fetch_records
from pipeline.load import ai_documents, dead_letter_records, init_db, load_batch
from pipeline.transform import transform_records


def _mock_response(status_code: int, payload: object = None) -> MagicMock:
    resp = MagicMock(spec=requests.Response)
    resp.status_code = status_code
    resp.json.return_value = payload
    if status_code >= 400:
        resp.raise_for_status.side_effect = requests.HTTPError(
            f"HTTP {status_code}", response=resp
        )
    else:
        resp.raise_for_status.return_value = None
    return resp


def test_fetch_records_retries_transient_503_then_succeeds() -> None:
    session = MagicMock(spec=requests.Session)
    session.get.side_effect = [
        _mock_response(503),
        _mock_response(200, {"hits": [{"objectID": "1", "title": "AI Pipeline"}]}),
    ]

    records = fetch_records(
        "https://example.com/api", max_retries=3, backoff_factor=0.0, session=session
    )

    assert len(records) == 1
    assert records[0]["objectID"] == "1"
    assert session.get.call_count == 2


def test_fetch_records_fails_immediately_on_404() -> None:
    session = MagicMock(spec=requests.Session)
    session.get.return_value = _mock_response(404)

    with pytest.raises(ExtractionError):
        fetch_records(
            "https://example.com/missing", max_retries=3, backoff_factor=0.0, session=session
        )

    assert session.get.call_count == 1


def test_transform_validates_deduplicates_and_quarantines() -> None:
    raw = [
        {
            "objectID": "42",
            "title": "  Scaling   RAG Pipelines  ",
            "url": "https://example.com/rag",
            "author": "alice",
            "points": 15,
            "created_at": "2026-01-10T12:00:00Z",
        },
        {
            "objectID": "42",
            "title": "Duplicate ID should be skipped",
        },
        {
            "objectID": "",
            "title": "Missing ID goes to dead letter",
        },
    ]

    valid, dead_letters = transform_records(raw)

    assert len(valid) == 1
    assert valid[0].title == "Scaling RAG Pipelines"
    assert valid[0].score == 15
    assert len(dead_letters) == 1
    assert "Missing ID" in dead_letters[0].raw_payload


def test_load_batch_upserts_and_preserves_dead_letters() -> None:
    engine = init_db("sqlite:///:memory:")
    raw_initial = [
        {
            "objectID": "100",
            "title": "Initial Title",
            "author": "bob",
            "points": 5,
            "created_at": "2026-01-10T12:00:00Z",
        },
        {"objectID": "bad", "title": ""},
    ]
    docs, dlq = transform_records(raw_initial)
    loaded, quarantined = load_batch(engine, docs, dlq)
    assert (loaded, quarantined) == (1, 1)

    # Re-ingesting same source_id should update rather than duplicate.
    raw_update = [
        {
            "objectID": "100",
            "title": "Updated Title",
            "author": "bob",
            "points": 25,
            "created_at": "2026-01-10T12:00:00Z",
        }
    ]
    docs_updated, dlq_updated = transform_records(raw_update)
    load_batch(engine, docs_updated, dlq_updated)

    with engine.connect() as conn:
        rows = conn.execute(select(ai_documents)).mappings().all()
        dlq_rows = conn.execute(select(dead_letter_records)).mappings().all()

    assert len(rows) == 1
    assert rows[0]["title"] == "Updated Title"
    assert rows[0]["score"] == 25
    assert len(dlq_rows) == 1
