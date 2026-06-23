import asyncio
import sys
from core.database import engine
from models.db_models import Base

async def init_db():
    """
    Asynchronously creates all tables in the database if they do not already exist.
    """
    print("INFO: Initializing database tables...")
    try:
        async with engine.begin() as conn:
            # run_sync bridges synchronous SQLAlchemy metadata calls to the async connection
            await conn.run_sync(Base.metadata.create_all)
        print("SUCCESS: Database tables created/verified successfully.")
    except Exception as e:
        print(f"ERROR: Failed to initialize database: {e}", file=sys.stderr)
        raise

if __name__ == "__main__":
    asyncio.run(init_db())
