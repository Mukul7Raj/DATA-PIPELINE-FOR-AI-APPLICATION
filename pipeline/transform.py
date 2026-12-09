"""Data validation and normalization for downstream AI datasets."""

from datetime import datetime, timezone
import hashlib
import json
import logging
from typing import Any

from pydantic import BaseModel, Field, ValidationError, field_validator

logger = logging.getLogger(__name__)


class AIDocument(BaseModel):
    """Validated, normalized record ready for storage and AI indexing."""

    source_id: str = Field(min_length=1, max_length=128)
    title: str = Field(min_length=1, max_length=512)
    url: str | None = Field(default=None, max_length=2048)
    author: str = Field(default="unknown", min_length=1, max_length=128)
    score: int = Field(default=0, ge=0)
    published_at: datetime
    content_hash: str = Field(min_length=64, max_length=64)

    @field_validator("title", "author", mode="before")
    @classmethod
    def _clean_text(cls, value: Any) -> str:
        if value is None:
            return ""
        return " ".join(str(value).split())


class DeadLetterRecord(BaseModel):
    """Invalid record preserved for audit/reprocessing so no payload is lost."""

    raw_payload: str
    error_reason: str


def transform_records(
    raw_records: list[dict[str, Any]],
) -> tuple[list[AIDocument], list[DeadLetterRecord]]:
    """Validate and normalize raw API records, quarantining invalid payloads."""
    valid: list[AIDocument] = []
    dead_letters: list[DeadLetterRecord] = []
    seen_ids: set[str] = set()

    for raw in raw_records:
        try:
            source_id = str(raw.get("objectID") or raw.get("id") or "").strip()
            if source_id in seen_ids:
                continue

            title = " ".join(str(raw.get("title") or "").split())
            url = raw.get("url")
            author = raw.get("author") or "unknown"
            score = raw.get("points") if raw.get("points") is not None else raw.get("score", 0)
            published_at = _parse_timestamp(raw.get("created_at"))
            content_hash = hashlib.sha256(
                f"{source_id}|{title}|{url or ''}".encode("utf-8")
            ).hexdigest()

            doc = AIDocument(
                source_id=source_id,
                title=title,
                url=str(url).strip() if url else None,
                author=author,
                score=int(score),
                published_at=published_at,
                content_hash=content_hash,
            )
            seen_ids.add(doc.source_id)
            valid.append(doc)
        except (ValidationError, ValueError, TypeError) as exc:
            logger.warning("Quarantined invalid record: %s", exc)
            dead_letters.append(
                DeadLetterRecord(
                    raw_payload=json.dumps(raw, default=str),
                    error_reason=str(exc),
                )
            )

    return valid, dead_letters


def _parse_timestamp(value: Any) -> datetime:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    if isinstance(value, str) and value.strip():
        normalized = value.strip().replace("Z", "+00:00")
        parsed = datetime.fromisoformat(normalized)
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
    return datetime.now(timezone.utc)
