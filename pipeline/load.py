"""Transactional database loader with idempotent upserts and dead-letter storage."""

from datetime import datetime, timezone
from typing import Sequence

from sqlalchemy import (
    Column,
    DateTime,
    Engine,
    Integer,
    MetaData,
    String,
    Table,
    Text,
    create_engine,
)
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert

from pipeline.transform import AIDocument, DeadLetterRecord

metadata = MetaData()

ai_documents = Table(
    "ai_documents",
    metadata,
    Column("source_id", String(128), primary_key=True),
    Column("title", String(512), nullable=False),
    Column("url", String(2048), nullable=True),
    Column("author", String(128), nullable=False),
    Column("score", Integer, nullable=False),
    Column("published_at", DateTime(timezone=True), nullable=False),
    Column("content_hash", String(64), nullable=False),
    Column("ingested_at", DateTime(timezone=True), nullable=False),
)

dead_letter_records = Table(
    "dead_letter_records",
    metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("raw_payload", Text, nullable=False),
    Column("error_reason", Text, nullable=False),
    Column("failed_at", DateTime(timezone=True), nullable=False),
)


def init_db(database_url: str) -> Engine:
    """Create database engine and ensure required tables exist."""
    engine = create_engine(database_url, pool_pre_ping=True, future=True)
    metadata.create_all(engine)
    return engine


def load_batch(
    engine: Engine,
    documents: Sequence[AIDocument],
    dead_letters: Sequence[DeadLetterRecord] = (),
) -> tuple[int, int]:
    """Persist validated documents (upsert) and dead-letter records in one transaction."""
    now = datetime.now(timezone.utc)
    insert_fn = sqlite_insert if engine.dialect.name == "sqlite" else pg_insert

    with engine.begin() as conn:
        if documents:
            rows = [
                {
                    "source_id": doc.source_id,
                    "title": doc.title,
                    "url": doc.url,
                    "author": doc.author,
                    "score": doc.score,
                    "published_at": doc.published_at,
                    "content_hash": doc.content_hash,
                    "ingested_at": now,
                }
                for doc in documents
            ]
            stmt = insert_fn(ai_documents).values(rows)
            stmt = stmt.on_conflict_do_update(
                index_elements=["source_id"],
                set_={
                    "title": stmt.excluded.title,
                    "url": stmt.excluded.url,
                    "author": stmt.excluded.author,
                    "score": stmt.excluded.score,
                    "published_at": stmt.excluded.published_at,
                    "content_hash": stmt.excluded.content_hash,
                    "ingested_at": stmt.excluded.ingested_at,
                },
            )
            conn.execute(stmt)

        if dead_letters:
            conn.execute(
                dead_letter_records.insert(),
                [
                    {
                        "raw_payload": item.raw_payload,
                        "error_reason": item.error_reason,
                        "failed_at": now,
                    }
                    for item in dead_letters
                ],
            )

    return len(documents), len(dead_letters)
