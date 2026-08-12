"""
config.py - Configuration management

Loads all environment-specific settings (DB creds, API keys, paths, batch size)
from environment variables, so nothing sensitive or environment-specific is
hardcoded in the pipeline code itself. Airflow, local dev, and CI all just
set different env vars / .env files against the same code.
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

# Load .env if present (local dev). In Airflow/production, real env vars
# are injected by the environment and this is a no-op.
load_dotenv()


@dataclass(frozen=True)
class DatabaseConfig:
    host: str
    port: int
    database: str
    username: str
    password: str

    @property
    def sqlalchemy_url(self) -> str:
        return (
            f"postgresql+psycopg2://{self.username}:{self.password}"
            f"@{self.host}:{self.port}/{self.database}"
        )


@dataclass(frozen=True)
class PipelineConfig:
    database: DatabaseConfig
    api_endpoint: str
    api_key: str
    input_path: Path
    output_path: Path
    batch_size: int = 1000
    log_level: str = "INFO"


def _require_env(key: str, default: str | None = None) -> str:
    value = os.getenv(key, default)
    if value is None:
        raise EnvironmentError(
            f"Missing required environment variable: {key}. "
            f"Copy .env.example to .env and fill in real values."
        )
    return value


def load_config() -> PipelineConfig:
    """Build a PipelineConfig entirely from environment variables."""
    db = DatabaseConfig(
        host=_require_env("DB_HOST", "localhost"),
        port=int(_require_env("DB_PORT", "5432")),
        database=_require_env("DB_NAME", "analytics"),
        username=_require_env("DB_USER", "pipeline_user"),
        password=_require_env("DB_PASSWORD", "secure_password"),
    )

    return PipelineConfig(
        database=db,
        api_endpoint=_require_env("API_ENDPOINT", "https://api.example.com/orders"),
        api_key=os.getenv("API_KEY", ""),
        input_path=Path(_require_env("INPUT_PATH", "./data/input")),
        output_path=Path(_require_env("OUTPUT_PATH", "./data/output")),
        batch_size=int(os.getenv("BATCH_SIZE", "1000")),
        log_level=os.getenv("LOG_LEVEL", "INFO"),
    )
