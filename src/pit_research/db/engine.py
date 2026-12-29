from collections.abc import Generator
from contextlib import contextmanager

from sqlalchemy import Engine, create_engine, event
from sqlalchemy.orm import Session, sessionmaker

from pit_research.config import get_settings


def _normalize_mariadb_url(url: str) -> str:
    if url.startswith("mariadb+"):
        return "mysql+" + url[len("mariadb+") :]
    if url.startswith("mariadb://"):
        return "mysql+pymysql://" + url[len("mariadb://") :]
    if url.startswith("mysql://"):
        return "mysql+pymysql://" + url[len("mysql://") :]
    return url


def create_db_engine(database_url: str | None = None) -> Engine:
    raw_url = database_url or get_settings().database_url
    url = _normalize_mariadb_url(raw_url)
    engine = create_engine(
        url,
        pool_pre_ping=True,
        future=True,
    )

    @event.listens_for(engine, "connect")
    def _configure_mariadb_session(dbapi_conn: object, _connection_record: object) -> None:
        cursor = dbapi_conn.cursor()  # type: ignore[attr-defined]
        try:
            cursor.execute("SET time_zone = '+00:00'")
            cursor.execute(
                "SET SESSION sql_mode = 'STRICT_ALL_TABLES,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION'"
            )
        finally:
            cursor.close()

    return engine


_engine: Engine | None = None
_session_factory: sessionmaker[Session] | None = None


def get_engine(database_url: str | None = None) -> Engine:
    global _engine, _session_factory
    if database_url is not None:
        return create_db_engine(database_url)
    if _engine is None:
        _engine = create_db_engine()
        _session_factory = sessionmaker(bind=_engine, autoflush=False, expire_on_commit=False)
    return _engine


def get_session_factory(database_url: str | None = None) -> sessionmaker[Session]:
    global _session_factory
    if database_url is not None:
        engine = create_db_engine(database_url)
        return sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
    if _session_factory is None:
        get_engine()
    assert _session_factory is not None
    return _session_factory


def get_session() -> Generator[Session, None, None]:
    factory = get_session_factory()
    session = factory()
    try:
        yield session
    finally:
        session.close()


@contextmanager
def session_scope(database_url: str | None = None) -> Generator[Session, None, None]:
    factory = get_session_factory(database_url)
    session = factory()
    try:
        yield session
        session.commit()
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()
