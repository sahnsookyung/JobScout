"""Exercise batch selection without relying on PostgreSQL row policies."""

import uuid
from unittest.mock import patch

import pytest
from sqlalchemy import create_engine, inspect
from sqlalchemy.orm import Session

from database.database import RLS_TENANT_INFO_KEY, worker_database_context
from database.models import JobPost, JobPostSource, JobRequirementUnit, Tenant
from database.repositories.job_post import JobPostRepository
from services.scorer_matcher.main import _maybe_enqueue_preparation_backfill


@pytest.mark.db
@pytest.mark.security
def test_batch_workers_are_scoped_even_with_target_ids(test_database: str) -> None:
    engine = create_engine(test_database)
    workspace, other, run = (uuid.uuid4() for _ in range(3))
    try:
        with Session(engine) as db:
            db.add_all([Tenant(id=t, name=str(t)) for t in (workspace, other)])
            db.flush()
            jobs = [
                JobPost(
                    tenant_id=t, title="Engineer", company="Fixture",
                    description="Role", description_recovery_run_id=str(run),
                    canonical_fingerprint=str(uuid.uuid4()),
                    requirements=[JobRequirementUnit(text="Python", req_type="required")],
                )
                for t in (workspace, other, None)
            ]
            db.add_all(jobs)
            db.flush()
            ids = [job.id for job in jobs]
            url = f"https://example.test/{run}"
            db.add(JobPostSource(job_post_id=ids[1], tenant_id=workspace, site="test", job_url=url))
            db.flush()
            db.expire_all()
            repo = JobPostRepository(db)
            assert repo.get_by_source("test", url, workspace) is None
            for scope, expected in zip((workspace, other, None), ids, strict=True):
                with worker_database_context(user_id=None, tenant_id=scope):
                    assert {j.id for j in repo.get_unextracted_jobs_by_ids(ids)} == {expected}
                    by_run = repo.get_unextracted_jobs_by_description_recovery_run(str(run))
                    assert [j.id for j in by_run] == [expected]
                    assert {j.id for j in repo.get_unextracted_jobs(1000)} & set(ids) == {expected}
                    embedded = [j for j in repo.get_unembedded_jobs(1000) if j.id in ids]
                    assert [j.id for j in embedded] == [expected]
                    assert not ({"benefits", "requirements"} & inspect(embedded[0]).unloaded)
                    assert {r.job_post_id for r in repo.get_unembedded_requirements()} & set(ids) == {expected}
            with worker_database_context(user_id=None, tenant_id=other):
                db.info[RLS_TENANT_INFO_KEY] = None
                assert [j.id for j in repo.get_unextracted_jobs_by_ids(ids)] == [ids[2]]
            for job in jobs:
                job.description = None
            db.flush()
            global_recovery = repo.claim_missing_description_recovery_jobs(limit=1000, run_id=str(run))
            assert {j.id for j in global_recovery} & set(ids) == {ids[2]}
            all_recovery = repo.claim_missing_description_recovery_jobs(
                limit=1000, run_id=str(run), all_tenants=True,
            )
            assert {j.id for j in all_recovery} >= set(ids)
    finally:
        engine.dispose()


def test_preparation_locks_and_queues_are_per_workspace() -> None:
    scopes = [str(uuid.uuid4()), str(uuid.uuid4()), None]
    stats = {"jobs_pending_extraction": 1, "jobs_pending_embedding": 1}
    with (
        patch("services.scorer_matcher.main.get_redis_client") as redis,
        patch("services.scorer_matcher.main.enqueue_job") as enqueue,
    ):
        for scope in scopes:
            with worker_database_context(user_id=uuid.uuid4(), tenant_id=scope):
                _maybe_enqueue_preparation_backfill(str(uuid.uuid4()), stats)
        assert len({call.args[0] for call in redis.return_value.set.call_args_list}) == 3
        payloads = [call.args[1] for call in enqueue.call_args_list]
        assert [p.get("tenant_id") for p in payloads] == [t for t in scopes for _ in range(2)]
        assert all("owner_id" not in p for p in payloads)
