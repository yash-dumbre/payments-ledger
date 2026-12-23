import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session, sessionmaker

from app.config import settings
from app.main import app, get_session
from app.models import Base


@pytest.fixture(scope="session")
def engine():
    eng = create_engine(settings.test_database_url, pool_size=20, max_overflow=20)
    Base.metadata.drop_all(eng)
    Base.metadata.create_all(eng)
    yield eng
    eng.dispose()


@pytest.fixture
def session(engine):
    with Session(engine) as s:
        yield s
        s.rollback()


@pytest.fixture
def clean_db(engine):
    with engine.begin() as conn:
        conn.execute(
            text(
                "TRUNCATE accounts, transfers, ledger_entries, "
                "idempotency_keys, outbox RESTART IDENTITY CASCADE"
            )
        )


@pytest.fixture
def client(engine, clean_db):
    TestSession = sessionmaker(engine, expire_on_commit=False)

    def override():
        with TestSession() as s:
            yield s

    app.dependency_overrides[get_session] = override
    with TestClient(app) as c:
        yield c
    app.dependency_overrides.clear()