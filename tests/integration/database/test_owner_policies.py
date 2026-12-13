"""Run as a disposable non-owner role. All DDL and fixtures roll back together."""

import secrets
import uuid
from pathlib import Path

import pytest
from sqlalchemy import create_engine, select, text, update
from sqlalchemy.engine import Connection
from sqlalchemy.exc import ProgrammingError

from database.database import ContextSession, database_context, set_database_context
from database.models import (
    JobBenefit,
    JobMatch,
    JobOfferingsProfile,
    JobPost,
    JobPostSource,
    JobRequirementUnit,
    JobRequirementUnitEmbedding,
    StructuredResume,
    Tenant,
    User,
)


def _seed_catalog_children(conn: Connection, jobs: list[uuid.UUID], scopes: tuple[uuid.UUID | None, ...]) -> None:
    conn.execute(JobPostSource.__table__.insert(), [
        {"job_post_id": job, "tenant_id": scope, "site": "test", "job_url": f"https://example.test/{job}"}
        for job, scope in zip(jobs, scopes, strict=True)
    ])
    # Reuse fixture UUIDs as requirement IDs so every assertion can compare job keys.
    conn.execute(JobRequirementUnit.__table__.insert(), [
        {"id": job, "job_post_id": job, "req_type": "required", "text": "Test"} for job in jobs
    ])
    conn.execute(JobRequirementUnitEmbedding.__table__.insert(), [
        {"job_requirement_unit_id": job, "embedding": [1.0] * 1024} for job in jobs
    ])
    conn.execute(JobOfferingsProfile.__table__.insert(), [{"job_post_id": job} for job in jobs])
    conn.execute(JobBenefit.__table__.insert(), [
        {"job_post_id": job, "category": "test", "text": "Test"} for job in jobs
    ])


def _check_catalog_access(
    db: ContextSession, jobs: list[uuid.UUID], visible: set[uuid.UUID], writable: uuid.UUID,
) -> None:
    for model, key in (
        (JobPost, JobPost.id),
        (JobPostSource, JobPostSource.job_post_id),
        (JobRequirementUnit, JobRequirementUnit.job_post_id),
        (JobRequirementUnitEmbedding, JobRequirementUnitEmbedding.job_requirement_unit_id),
        (JobOfferingsProfile, JobOfferingsProfile.job_post_id),
        (JobBenefit, JobBenefit.job_post_id),
    ):
        assert set(db.scalars(select(key).where(key.in_(jobs)))) == visible, model
        statement = update(model.__table__).where(key.in_(jobs)).values({key: key}).returning(key)
        assert set(db.scalars(statement)) == {writable}, model


@pytest.mark.db
@pytest.mark.security
def test_login_can_select_workspace_without_reusing_cached_rows(
    test_database: str, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("JOBSCOUT_CLOUD_ACTIVATE_RLS", "false")
    engine = create_engine(test_database)
    owner, other, tenant = (uuid.uuid4() for _ in range(3))
    try:
        with engine.connect() as conn:
            conn.exec_driver_sql("SET LOCAL TIME ZONE 'Asia/Tokyo'")
            conn.execute(User.__table__.insert(), {"id": owner, "email": f"{owner}@example.test"})
            with ContextSession(bind=conn, join_transaction_mode="create_savepoint") as db:
                set_database_context(db, user_id=owner)
                account = db.get(User, owner)
                assert db.scalar(text("SHOW TIME ZONE")) == "UTC"
                assert db.scalar(text("SELECT timezone('UTC', now())::timestamptz = now()"))
                set_database_context(db, user_id=owner, tenant_id=tenant)
                assert account not in db
                assert db.scalar(text("SELECT current_setting('jobscout.tenant_id')")) == str(tenant)
                scoped = db.get(User, owner)
                assert scoped is not account
                with pytest.raises(RuntimeError, match="fresh session"):
                    set_database_context(db, user_id=other, tenant_id=tenant)
                scoped.display_name = "In progress"
                with pytest.raises(RuntimeError, match="fresh session"):
                    set_database_context(db, user_id=owner)
                db.rollback()
                assert conn.scalar(text("SHOW TIME ZONE")) == "Asia/Tokyo"
    finally:
        engine.dispose()


@pytest.mark.db
@pytest.mark.security
def test_restricted_role_and_signed_context(test_database: str, monkeypatch: pytest.MonkeyPatch) -> None:
    engine = create_engine(test_database)
    role = "test_runtime_" + uuid.uuid4().hex
    secret = secrets.token_hex(32)
    monkeypatch.setenv("JOBSCOUT_CLOUD_ACTIVATE_RLS", "true")
    monkeypatch.setenv("JOBSCOUT_DB_CONTEXT_SECRET", secret)
    a, b, t, other = (uuid.uuid4() for _ in range(4))
    query = select(StructuredResume.owner_id)
    policy_path = Path(__file__).resolve().parents[3] / "database/rls/owner_policies.sql"

    try:
        with engine.connect() as conn:
            if not conn.scalar(text("SELECT rolsuper FROM pg_roles WHERE rolname = current_user")):
                pytest.skip("Test database must support transactional role provisioning")
            conn.exec_driver_sql("CREATE EXTENSION IF NOT EXISTS pgcrypto")
            conn.exec_driver_sql(f"CREATE ROLE {role} NOLOGIN")
            conn.execute(User.__table__.insert(), [
                {"id": x, "email": f"{x}@example.test"} for x in (a, b)
            ])
            conn.execute(Tenant.__table__.insert(), [{"id": x, "name": str(x)} for x in (t, other)])
            conn.execute(StructuredResume.__table__.insert(), [
                {"owner_id": x, "resume_fingerprint": str(x), "extracted_data": {}} for x in (a, b)
            ])
            jobs = [uuid.uuid4() for _ in range(4)]
            conn.execute(JobPost.__table__.insert(), [
                {"id": key, "tenant_id": scope, "canonical_fingerprint": str(key), "title": "Job", "company": "Test"}
                for key, scope in zip(jobs, (t, other, None, other))
            ])
            _seed_catalog_children(conn, jobs, (t, other, None, other))
            conn.execute(JobMatch.__table__.insert(), [
                {"owner_id": owner, "job_post_id": job, "tenant_id": scope, "resume_fingerprint": str(owner)}
                for owner, job, scope in [(a, jobs[0], t), (b, jobs[0], t), (a, jobs[1], other),
                                          (a, jobs[2], None), (a, jobs[3], t)]
            ])
            conn.exec_driver_sql(policy_path.read_text().replace("%", "%%"))
            conn.execute(text("INSERT INTO jobscout_rls.context_key(secret) VALUES (:key)"),
                         {"key": secret.encode()})
            conn.exec_driver_sql(f"GRANT USAGE ON SCHEMA public TO {role}")
            conn.exec_driver_sql(f"GRANT USAGE ON SCHEMA jobscout_rls TO {role}")
            conn.exec_driver_sql(f"GRANT EXECUTE ON FUNCTION jobscout_rls.identity() TO {role}")
            conn.exec_driver_sql(f"GRANT SELECT, UPDATE ON ALL TABLES IN SCHEMA public TO {role}")

            with ContextSession(bind=conn, join_transaction_mode="create_savepoint") as db:
                with pytest.raises(RuntimeError, match="non-owner"):
                    db.execute(query)
            conn.exec_driver_sql(f"SET LOCAL ROLE {role}")
            assert conn.execute(query).all() == []
            with database_context(user_id=a, tenant_id=t):
                with ContextSession(bind=conn, join_transaction_mode="create_savepoint") as db:
                    assert db.scalars(query).all() == [a]
                    assert set(db.scalars(select(JobMatch.job_post_id))) == {jobs[0], jobs[2]}
                    _check_catalog_access(db, jobs, {jobs[0], jobs[2]}, jobs[0])
                    db.commit()
                    assert db.scalars(query).all() == [a]
                    db.execute(text("SELECT set_config('jobscout.user_id', :b, true)"), {"b": str(b)})
                    assert db.scalars(query).all() == []
                    db.rollback()
                    with pytest.raises(ProgrammingError, match="row-level security"):
                        db.execute(text("UPDATE structured_resume SET owner_id = :b"), {"b": b})
                    db.rollback()
                    assert db.scalars(query).all() == [a]
                with ContextSession(bind=conn, join_transaction_mode="create_savepoint") as db:
                    set_database_context(db, user_id=b, tenant_id=None)
                    assert db.scalars(query).all() == [b]
                    assert db.scalar(text("SELECT current_setting('jobscout.tenant_id')")) == ""
                    _check_catalog_access(db, jobs, {jobs[2]}, jobs[2])
            with ContextSession(bind=conn, join_transaction_mode="create_savepoint") as db:
                assert db.scalars(query).all() == []
            for table in ("job_benefit", "structured_resume"):
                conn.exec_driver_sql("RESET ROLE")
                conn.exec_driver_sql(f"ALTER TABLE {table} NO FORCE ROW LEVEL SECURITY")
                conn.exec_driver_sql(f"SET LOCAL ROLE {role}")
                with ContextSession(bind=conn, join_transaction_mode="create_savepoint") as db:
                    with pytest.raises(RuntimeError, match="protected tables"):
                        db.execute(query)
                conn.exec_driver_sql("RESET ROLE")
                conn.exec_driver_sql(f"ALTER TABLE {table} FORCE ROW LEVEL SECURITY")
    finally:
        engine.dispose()
