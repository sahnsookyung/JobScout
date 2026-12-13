import contextlib
import os
import threading
from contextvars import ContextVar

from sqlalchemy import create_engine, event, text
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.orm import Session, sessionmaker

from core.config_loader import load_config_data
from database.context_signing import (
    database_context_signing_enabled,
    sign_database_context,
)

DEFAULT_DATABASE_URL = "postgresql://user:password@localhost:5432/jobscout"
_engine_lock = threading.Lock()
RLS_USER_INFO_KEY = "jobscout.user_id"
RLS_TENANT_INFO_KEY = "jobscout.tenant_id"
RLS_SIGNATURE_INFO_KEY = "jobscout.context_signature"
_worker_user_id: ContextVar[str | None] = ContextVar("jobscout_worker_user_id", default=None)
_worker_tenant_id: ContextVar[str | None] = ContextVar("jobscout_worker_tenant_id", default=None)

# Keep this list in sync with the tables in rls/owner_policies.sql. The hosted layer
# manages its own activation migration. Never assume signing implies enforcement.
RLS_TABLES = (
    "users", "user_auth_identity", "user_files", "user_feature_capability",
    "candidate_preferences", "structured_resume", "resume_processing_state",
    "resume_upload", "resume_section_embedding", "resume_evidence_unit_embedding",
    "job_match", "job_match_requirement", "match_selection_run", "match_selection_item",
    "llm_match_evaluation", "resume_variant", "notification_tracker",
    "user_notification_settings", "user_notification_channel", "pipeline_run",
    "pipeline_run_stage", "job_post", "job_post_source", "job_requirement_unit",
    "job_requirement_unit_embedding", "job_offerings_profile", "job_benefit", "tenant",
)
# Existing database defaults and provisioning functions produce UTC wall times.
# Convert those times to timestamptz in UTC even on a non-UTC database host.
_SET_CONTEXT_SQL = """
    SELECT pg_catalog.set_config('TimeZone', 'UTC', true),
           pg_catalog.set_config('jobscout.user_id', :user_id, true),
           pg_catalog.set_config('jobscout.tenant_id', :tenant_id, true),
           pg_catalog.set_config('jobscout.context_signature', :signature, true)
"""
_SET_CONTEXT = text(_SET_CONTEXT_SQL)
_SET_SIGNED_CONTEXT = text(_SET_CONTEXT_SQL + """
    , NOT EXISTS (
        SELECT 1 FROM pg_catalog.unnest(CAST(:tables AS text[])) AS expected(name)
        LEFT JOIN pg_catalog.pg_class AS c ON c.oid = pg_catalog.to_regclass(expected.name)
        WHERE c.oid IS NULL OR NOT c.relrowsecurity OR NOT c.relforcerowsecurity
           OR NOT pg_catalog.row_security_active(c.oid)
           OR pg_catalog.pg_has_role(c.relowner, 'USAGE')
    ) AS protected
""")


def current_database_user_id() -> str | None:
    """Return the server-installed request/message owner, never a tenant owner."""
    return _worker_user_id.get()


def current_database_tenant_id() -> str | None:
    """Return the trusted workspace installed for this request or worker."""
    return _worker_tenant_id.get()


class ContextSession(Session):
    """Session carrying transaction-scoped identity for PostgreSQL RLS."""


def session_database_identity(session: Session) -> tuple[str | None, str | None]:
    """Resolve the same trusted account and workspace for SQL and row policies."""
    # An explicit identity is a pair. Never borrow a missing half from the
    # surrounding worker, even when an explicit global tenant is None.
    info = getattr(session, "info", None)
    if isinstance(info, dict) and (RLS_USER_INFO_KEY in info or RLS_TENANT_INFO_KEY in info):
        return info.get(RLS_USER_INFO_KEY), info.get(RLS_TENANT_INFO_KEY)
    return current_database_user_id(), current_database_tenant_id()


def _apply_database_context(connection: Connection, session: Session) -> None:
    user_id, tenant_id = session_database_identity(session)
    params = {
        "user_id": "" if user_id is None else str(user_id),
        "tenant_id": "" if tenant_id is None else str(tenant_id),
        "signature": "",
    }
    if database_context_signing_enabled():
        params["signature"] = sign_database_context(user_id=user_id, tenant_id=tenant_id)
        result = connection.execute(_SET_SIGNED_CONTEXT, {**params, "tables": list(RLS_TABLES)})
        if result.one().protected is not True:
            raise RuntimeError("Forced RLS requires protected tables and a non-owner runtime role")
    else:
        connection.execute(_SET_CONTEXT, params)


@event.listens_for(ContextSession, "after_begin")
def _reapply_database_context(session, transaction, connection) -> None:
    """Reinstall RLS settings after commit and on pooled connection reuse."""
    del transaction
    _apply_database_context(connection, session)


def set_database_context(
    session: Session,
    *,
    user_id: object,
    tenant_id: object | None = None,
) -> None:
    """Store RLS identity on a session and apply it to the current transaction."""
    identity = (str(user_id), None if tenant_id is None else str(tenant_id))
    previous = (session.info.get(RLS_USER_INFO_KEY), session.info.get(RLS_TENANT_INFO_KEY))
    if previous != identity and isinstance(session, Session):
        if session.new or session.dirty or session.deleted:
            raise RuntimeError("Use a fresh session when changing database identity")
        if session.identity_map:
            if previous[0] != identity[0]:
                raise RuntimeError("Use a fresh session when changing database identity")
            # Authentication loads the account's memberships before it knows
            # the workspace. Never reuse a cached ORM row across that boundary.
            session.expunge_all()
    session.info[RLS_USER_INFO_KEY], session.info[RLS_TENANT_INFO_KEY] = identity

    if session.in_transaction():
        connection = session.connection()
        _apply_database_context(connection, session)


@contextlib.contextmanager
def database_context(
    *,
    user_id: object | None,
    tenant_id: object | None,
):
    """Install one request or message identity for every session it opens."""
    user_token = _worker_user_id.set(str(user_id) if user_id is not None else None)
    tenant_token = _worker_tenant_id.set(str(tenant_id) if tenant_id is not None else None)
    try:
        yield
    finally:
        _worker_tenant_id.reset(tenant_token)
        _worker_user_id.reset(user_token)


@contextlib.contextmanager
def worker_database_context(
    *,
    user_id: object | None,
    tenant_id: object | None,
):
    """Install one worker message's owner and tenant context."""
    with database_context(user_id=user_id, tenant_id=tenant_id):
        yield


class _EngineCache:
    __slots__ = ("database_url", "engine", "session_factory")

    def __init__(self) -> None:
        self.database_url: str | None = None
        self.engine: Engine | None = None
        self.session_factory = None


_cache = _EngineCache()


def _resolve_database_url() -> str:
    if url := os.environ.get("DATABASE_URL"):
        return url
    raw_config = load_config_data()
    database_config = raw_config.get("database") or {}
    return database_config.get("url") or DEFAULT_DATABASE_URL

def get_database_url() -> str:
    """Resolve the current database URL from config and environment."""
    return _resolve_database_url()


def _ensure_session_factory():
    """Build or reuse a session factory for the current database URL."""
    database_url = get_database_url()
    with _engine_lock:
        if _cache.session_factory is None or _cache.database_url != database_url:
            if _cache.engine is not None:
                _cache.engine.dispose()
            _cache.engine = create_engine(database_url)
            _cache.session_factory = sessionmaker(
                autocommit=False,
                autoflush=False,
                bind=_cache.engine,
                class_=ContextSession,
            )
            _cache.database_url = database_url
    return _cache.session_factory


def get_engine() -> Engine:
    """Return the active engine for the current configured database."""
    _ensure_session_factory()
    assert _cache.engine is not None
    return _cache.engine


class _SessionLocalProxy:
    """Callable proxy that binds sessions lazily to the active database."""

    def __call__(self, *args, **kwargs):
        return _ensure_session_factory()(*args, **kwargs)


class _EngineProxy:
    """Attribute proxy that exposes the current active engine lazily."""

    def __getattr__(self, name):
        return getattr(get_engine(), name)


engine = _EngineProxy()
SessionLocal = _SessionLocalProxy()

def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()

@contextlib.contextmanager
def db_session_scope():
    """Provide a transactional scope around a series of operations."""
    session = SessionLocal()
    try:
        yield session
        session.commit()
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()
