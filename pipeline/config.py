"""Runtime configuration loaded from environment variables."""

from dataclasses import dataclass
import os

from dotenv import load_dotenv


@dataclass(frozen=True)
class Settings:
    """Pipeline configuration with sensible defaults."""

    api_url: str = "https://hn.algolia.com/api/v1/search?query=AI&tags=story&hitsPerPage=20"
    database_url: str = "postgresql+psycopg2://postgres:postgres@localhost:5432/ai_pipeline"
    request_timeout: float = 10.0
    max_retries: int = 3
    backoff_factor: float = 1.0

    @classmethod
    def from_env(cls) -> "Settings":
        """Load settings from `.env` and process environment."""
        load_dotenv()
        return cls(
            api_url=os.getenv("API_URL", cls.api_url),
            database_url=os.getenv("DATABASE_URL", cls.database_url),
            request_timeout=float(os.getenv("REQUEST_TIMEOUT", str(cls.request_timeout))),
            max_retries=int(os.getenv("MAX_RETRIES", str(cls.max_retries))),
            backoff_factor=float(os.getenv("BACKOFF_FACTOR", str(cls.backoff_factor))),
        )
