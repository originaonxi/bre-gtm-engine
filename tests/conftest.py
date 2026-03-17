"""Shared test fixtures."""

import asyncio
import json
import os
from pathlib import Path
from uuid import uuid4

import asyncpg
import pytest
import pytest_asyncio

TEST_DB_URL = os.environ.get(
    "TEST_DATABASE_URL",
    "postgresql://bre:bre_local_dev@localhost:5432/bre_gtm_test",
)


@pytest.fixture(scope="session")
def event_loop():
    loop = asyncio.new_event_loop()
    yield loop
    loop.close()


@pytest_asyncio.fixture(scope="session")
async def db_pool():
    """Create a test database pool. Requires bre_gtm_test DB to exist."""
    pool = await asyncpg.create_pool(TEST_DB_URL, min_size=2, max_size=5)
    # Apply schema
    schema_path = Path(__file__).parent.parent / "database" / "schema.sql"
    schema_sql = schema_path.read_text()
    async with pool.acquire() as conn:
        await conn.execute(schema_sql)
    yield pool
    await pool.close()


@pytest_asyncio.fixture
async def db_conn(db_pool):
    """Get a connection wrapped in a transaction that rolls back after test."""
    conn = await db_pool.acquire()
    tx = conn.transaction()
    await tx.start()
    yield conn
    await tx.rollback()
    await db_pool.release(conn)


@pytest.fixture
def synthetic_signals():
    """Load synthetic signal fixtures."""
    fixtures_path = Path(__file__).parent / "fixtures" / "synthetic_signals.json"
    return json.loads(fixtures_path.read_text())


@pytest.fixture
def run_id():
    return uuid4()
