from typing import AsyncGenerator
from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker, AsyncSession
from core.config import settings

# 1. Initialize the async database engine
# pool_pre_ping=True checks the health of connections before using them, preventing stale connection errors
engine = create_async_engine(
    settings.DATABASE_URL,
    pool_pre_ping=True,
    echo=False
)

# 2. Setup the async session maker
# expire_on_commit=False prevents SQLAlchemy from trying to re-fetch database rows after a session commit,
# which is crucial for predictable async object access
AsyncSessionLocal = async_sessionmaker(
    bind=engine,
    class_=AsyncSession,
    expire_on_commit=False
)

async def get_db() -> AsyncGenerator[AsyncSession, None]:
    """
    FastAPI dependency that yields a database session.
    Guarantees session rollback on exception and clean closure to avoid connection leaks.
    """
    async with AsyncSessionLocal() as session:
        try:
            yield session
        except Exception:
            await session.rollback()
            raise
        finally:
            await session.close()
