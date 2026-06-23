from pydantic_settings import BaseSettings, SettingsConfigDict
from pydantic import field_validator

class Settings(BaseSettings):
    DATABASE_URL: str = "postgresql://postgres:postgres_password@localhost:5432/fintech_transactions"
    REDIS_URL: str = "redis://localhost:6379/0"
    GEMINI_API_KEY: str = "mock-api-key-replace-me"

    @field_validator("DATABASE_URL", mode="before")
    @classmethod
    def ensure_asyncpg_driver(cls, v: str) -> str:
        """
        Ensures the database connection URL starts with postgresql+asyncpg://
        as required by SQLAlchemy async connections.
        """
        if v.startswith("postgresql://"):
            return v.replace("postgresql://", "postgresql+asyncpg://", 1)
        return v

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore"
    )

settings = Settings()
