"""
Database connection and session management.

By default this points at a local PostgreSQL instance. PostgreSQL is
recommended (not SQLite) because the concurrency guarantees in
booking_service.py rely on row-level atomic UPDATE semantics that
Postgres handles well under concurrent load.

Set the DATABASE_URL environment variable to override, e.g.:
    export DATABASE_URL="postgresql://user:password@localhost:5432/booking_db"
"""

import os
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://postgres:postgres@localhost:5432/booking_db"
)

engine = create_engine(DATABASE_URL, pool_pre_ping=True)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)


def get_db():
    """FastAPI dependency that yields a DB session and ensures it's closed."""
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def init_db():
    """Create all tables. Call once at startup / from a setup script."""
    from models import Base
    Base.metadata.create_all(bind=engine)
