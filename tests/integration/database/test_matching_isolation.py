"""Exercise match retrieval and refresh without the protection of row policies."""

import uuid
from contextlib import nullcontext
from unittest.mock import patch

import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session

from core.embedding_contract import current_embedding_space
from database.database import RLS_TENANT_INFO_KEY, RLS_USER_INFO_KEY
from database.models import JobMatch, JobPost, Tenant, User
from database.repository import JobRepository
from services.scorer_matcher.main import _job_preparation_stats


@pytest.mark.db
@pytest.mark.security
def test_matching_cache_is_local_to_owner_and_workspace(test_database: str) -> None:
    engine = create_engine(test_database)
    owner, peer, tenant, foreign = (uuid.uuid4() for _ in range(4))
    fingerprint = str(uuid.uuid4())
    vector = [1.0] + [0.0] * 1023
    space = current_embedding_space()
    try:
        with Session(engine) as db:
            db.add_all([User(id=x, email=f"{x}@example.test") for x in (owner, peer)])
            db.add_all([Tenant(id=x, name=str(x)) for x in (tenant, foreign)])
            db.flush()
            jobs = [
                JobPost(
                    title="Engineer", company="Fixture", tenant_id=t, content_hash=fingerprint,
                    canonical_fingerprint=str(uuid.uuid4()), summary_embedding=vector,
                    is_extracted=True, is_embedded=True, embedding_space=space,
                ) for t in (tenant, tenant, foreign, None)
            ]
            db.add_all(jobs)
            db.flush()
            records = [
                JobMatch(
                    owner_id=user, job_post_id=job.id, tenant_id=job.tenant_id,
                    resume_fingerprint=fingerprint, job_content_hash=fingerprint,
                    embedding_space=space, status="active",
                ) for user, job in zip((peer, owner, owner, owner), jobs)
            ]
            db.add_all(records)
            db.flush()
            repo = JobRepository(db)
            scope = {"tenant_id": tenant, "owner_id": owner}
            assert repo.count_pending_matching_jobs(fingerprint, **scope) == 1
            assert repo.count_reusable_matches_for_resume(fingerprint, **scope) == 1
            assert repo.get_reusable_matches_for_resume(fingerprint, **scope) == [records[1]]
            assert repo.get_reusable_matches_for_resume(fingerprint, owner_id=owner) == [records[3]]
            dense = repo.get_top_jobs_by_summary_embedding(
                vector, 10, **scope, exclude_reusable_resume_fingerprint=fingerprint,
            )
            lexical = repo.get_top_jobs_by_lexical_query(
                "engineer", resume_embedding=vector, **scope,
                exclude_reusable_resume_fingerprint=fingerprint,
            )
            assert [row[0].id for row in dense] == [jobs[0].id]
            assert [row[0].id for row in lexical] == [jobs[0].id]
            with patch("services.scorer_matcher.main.job_uow", return_value=nullcontext(repo)):
                stats = _job_preparation_stats(fingerprint, **scope)
            assert stats["jobs_seen"] == stats["jobs_ready_to_score"] == 2
            assert stats["jobs_pending_matching"] == 1
            db.info.update({RLS_USER_INFO_KEY: str(owner), RLS_TENANT_INFO_KEY: str(tenant)})
            assert repo.get_reusable_matches_for_resume(fingerprint, tenant_id=tenant) == [records[1]]
            with patch("services.scorer_matcher.main.job_uow", return_value=nullcontext(repo)):
                visible = _job_preparation_stats(fingerprint)
            assert visible["jobs_ready_to_score"] == 3
            assert visible["jobs_pending_matching"] == 1
            assert visible["jobs_matching_processed_fresh"] == 2
            assert repo.match.invalidate_matches_for_resume_except(fingerprint, [], **scope) == 1
            db.flush()
            assert [m.status for m in records] == ["active", "stale", "active", "active"]
            assert repo.match.activate_matches_by_ids([records[0].id, records[2].id], **scope) == 0
            assert db.scalar(select(JobMatch.status).where(JobMatch.id == records[1].id)) == "stale"
    finally:
        engine.dispose()
