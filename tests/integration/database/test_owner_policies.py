"""Run as a disposable non-owner role. All DDL and fixtures roll back together."""

import secrets
import uuid
from pathlib import Path

import pytest
from sqlalchemy import create_engine, select, text
from sqlalchemy.exc import ProgrammingError

from database.database import ContextSession, database_context, set_database_context
from database.models import JobMatch, JobPost, StructuredResume, Tenant, User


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
            conn.execute(JobMatch.__table__.insert(), [
                {"owner_id": owner, "job_post_id": job, "tenant_id": scope, "resume_fingerprint": str(owner)}
                for owner, job, scope in [(a, jobs[0], t), (b, jobs[0], t), (a, jobs[1], other),
                                          (a, jobs[2], None), (a, jobs[3], t)]
            ])
            conn.exec_driver_sql(policy_path.read_text().replace("%", "%%"))
            conn.execute(text("INSERT INTO jobscout_rls.context_key(secret) VALUES (:key)"),
                         {"key": secret.encode()})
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
            with ContextSession(bind=conn, join_transaction_mode="create_savepoint") as db:
                assert db.scalars(query).all() == []
            conn.exec_driver_sql("RESET ROLE")
            conn.exec_driver_sql("ALTER TABLE structured_resume DISABLE ROW LEVEL SECURITY")
            conn.exec_driver_sql(f"SET LOCAL ROLE {role}")
            with ContextSession(bind=conn, join_transaction_mode="create_savepoint") as db:
                with pytest.raises(RuntimeError, match="protected tables"):
                    db.execute(query)
    finally:
        engine.dispose()
