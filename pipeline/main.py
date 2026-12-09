"""Entrypoint orchestrating Extract -> Transform/Validate -> Load."""

import logging

from pipeline.config import Settings
from pipeline.extract import fetch_records
from pipeline.load import init_db, load_batch
from pipeline.transform import transform_records

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)


def run_pipeline(settings: Settings | None = None) -> tuple[int, int]:
    """Run one full ETL cycle and return (loaded_count, quarantined_count)."""
    cfg = settings or Settings.from_env()
    logger.info("Extracting records from %s", cfg.api_url)
    raw_records = fetch_records(
        cfg.api_url,
        timeout=cfg.request_timeout,
        max_retries=cfg.max_retries,
        backoff_factor=cfg.backoff_factor,
    )

    valid_docs, dead_letters = transform_records(raw_records)
    engine = init_db(cfg.database_url)
    loaded, quarantined = load_batch(engine, valid_docs, dead_letters)
    logger.info("ETL complete: loaded=%d, quarantined=%d", loaded, quarantined)
    return loaded, quarantined


if __name__ == "__main__":
    run_pipeline()
