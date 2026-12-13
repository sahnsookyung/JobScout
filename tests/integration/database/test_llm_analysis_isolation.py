"""Exercise evaluation cache keys, selection and detail reads without RLS."""

import json
from collections.abc import Iterator
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import Mock, patch
from uuid import UUID, uuid4

import pytest
from sqlalchemy import create_engine, delete
from sqlalchemy.orm import Session

from core import llm_evaluation_queue as tasks
from core.config_loader import LlmJudgeRuntimeConfig, MatchLlmJudgeConfig
from core.llm_evaluation import LlmJudgeCooldownError, MatchLlmEvaluationService, evaluation_public_dict
from core.llm_evaluation_queue import _claim_evaluation_for_execution, enqueue_stale_or_retryable_evaluations
from database.database import worker_database_context
from database.models import (
    JobMatch,
    JobMatchRequirement,
    JobPost,
    JobRequirementUnit,
    MatchSelectionItem,
    MatchSelectionRun,
    StructuredResume,
    Tenant,
    User,
)
from database.models.resume import generate_file_fingerprint, generate_resume_fingerprint
from web.backend.exceptions import MatchNotFoundException
from web.backend.services.match_service import MatchService

pytestmark = [pytest.mark.db, pytest.mark.security]


@pytest.fixture
def analysis_db(test_database: str) -> Iterator[Session]:
    engine = create_engine(test_database)
    try:
        with engine.connect() as conn:
            conn.begin()
            with Session(conn, join_transaction_mode="create_savepoint") as db:
                yield db
    finally:
        engine.dispose()


def _judge(db: Session, provider: Mock) -> MatchLlmEvaluationService:
    runtime = LlmJudgeRuntimeConfig(base_url="http://localhost", model="fixture", providers=[])
    judge = MatchLlmJudgeConfig(enabled=True, runtime=runtime)
    config = SimpleNamespace(matching=SimpleNamespace(llm_judge=judge))
    return MatchLlmEvaluationService(db, config=config, llm_provider=provider)


def _create_match(db: Session, job: JobPost, owner: UUID) -> JobMatch:
    raw_hash = generate_file_fingerprint(b"Identical resume file")
    fingerprint = generate_resume_fingerprint(owner, raw_hash)
    db.add(User(id=owner, email=f"{owner}@example.test"))
    db.add(job)
    db.flush()
    db.add(StructuredResume(
        owner_id=owner, resume_fingerprint=fingerprint, extracted_data={"skills": ["Python"]},
    ))
    match = JobMatch(
        owner_id=owner, tenant_id=job.tenant_id, job_post_id=job.id, resume_fingerprint=fingerprint,
    )
    db.add(match)
    db.flush()
    return match


def _result(score: int) -> dict[str, object]:
    return {"score": score, "summary": f"Review {score}", "confidence": 0.9, "verdict": "good"}


def test_provider_cooldown_blocks_manual_and_worker_retries(analysis_db: Session) -> None:
    owner = uuid4()
    db = analysis_db
    match = _create_match(db, JobPost(
        title="Engineer", company="Fixture", canonical_fingerprint=str(uuid4()),
    ), owner)
    provider = Mock(spec=["extract_structured_data"])
    error = RuntimeError("private provider message")
    error.status_code = 429
    error.response = SimpleNamespace(headers={"retry-after": "120"})
    provider.extract_structured_data.side_effect = error
    judge = _judge(db, provider)
    result = judge.generate_for_match(match.id, owner_id=owner).evaluation
    response = evaluation_public_dict(result)
    assert 0 < response["retry_after_seconds"] <= 120
    assert "private provider message" not in str(response)
    assert "limiting requests" in response["provider_status_message"]

    with patch.object(judge, "_check_daily_quota") as quota:
        with pytest.raises(LlmJudgeCooldownError):
            judge.retry_evaluation(match.id, result.id, owner_id=owner)
        with pytest.raises(LlmJudgeCooldownError):
            judge.start_for_match(match.id, owner_id=owner, force=True)
        quota.assert_not_called()
    connection = db.connection()

    def worker_session() -> Session:
        return Session(connection, join_transaction_mode="create_savepoint")

    with (
        patch("core.llm_evaluation_queue.SessionLocal", worker_session),
        patch("core.llm_evaluation_queue.enqueue_llm_evaluation") as enqueue,
    ):
        enqueue_stale_or_retryable_evaluations()
        assert all(call.args[0] != result.id for call in enqueue.call_args_list)
        assert not _claim_evaluation_for_execution(str(result.id), owner_id=owner)
        expired = datetime.now(timezone.utc) - timedelta(minutes=2)
        result.analysis = {"queue": {"next_retry_at": expired.isoformat(), "retry_after_seconds": 120}}
        db.flush()
        assert evaluation_public_dict(result)["retry_after_seconds"] == 0
        assert _claim_evaluation_for_execution(str(result.id), owner_id=owner)
    provider.extract_structured_data.assert_called_once()


def test_exhausted_review_requires_manual_retry_after_cooldown(analysis_db: Session) -> None:
    db = analysis_db
    owner = uuid4()
    match = _create_match(db, JobPost(
        title="Analyst", company="Fixture", canonical_fingerprint=str(uuid4()),
    ), owner)
    provider = Mock(spec=["extract_structured_data"])
    error = RuntimeError("rate limited")
    error.status_code = 429
    error.response = SimpleNamespace(headers={"retry-after": "120"})
    provider.extract_structured_data.side_effect = error
    evaluation = _judge(db, provider).generate_for_match(match.id, owner_id=owner).evaluation
    connection = db.connection()
    job = SimpleNamespace(retries_left=0, connection=Mock())

    def worker_session() -> Session:
        return Session(connection, join_transaction_mode="create_savepoint")

    with (
        patch.object(tasks, "SessionLocal", worker_session),
        patch.object(tasks, "get_current_job", return_value=job),
        patch.object(tasks, "get_llm_evaluation_queue_pause_status", return_value={}),
        patch.object(tasks, "_claim_evaluation_for_execution", return_value=True),
        patch.object(tasks, "MatchLlmEvaluationService") as service,
        patch.object(tasks, "_release_public_task_slot_safely") as release,
        patch.object(tasks, "enqueue_llm_evaluation") as enqueue,
    ):
        service.return_value.resume_pending_evaluation.return_value = evaluation
        with pytest.raises(tasks.RetryableLlmEvaluationError):
            tasks.process_llm_evaluation_task(str(evaluation.id), owner_id=str(owner))
        release.assert_called_once_with(str(evaluation.id), job.connection)
        db.refresh(evaluation)
        response = evaluation_public_dict(evaluation)
        assert response["queue_state"] == "retry_exhausted"
        assert "Automatic retries have stopped" in response["provider_status_message"]
        assert response["retryable"]
        tasks.enqueue_stale_or_retryable_evaluations(enqueue_reason="operator_retry")
        assert all(call.args[0] != evaluation.id for call in enqueue.call_args_list)
        expired = datetime.now(timezone.utc) - timedelta(minutes=2)
        evaluation.analysis = {"queue": {"queue_state": "retry_exhausted", "next_retry_at": expired.isoformat()}}
        db.flush()
        tasks.enqueue_stale_or_retryable_evaluations()
        assert all(call.args[0] != evaluation.id for call in enqueue.call_args_list)
        tasks.enqueue_stale_or_retryable_evaluations(enqueue_reason="operator_retry")
        assert any(call.args[0] == evaluation.id for call in enqueue.call_args_list)


def test_selection_and_analysis_isolated_for_identical_inputs(analysis_db: Session) -> None:
    db = analysis_db
    owner, peer, tenant, other = (uuid4() for _ in range(4))
    db.add_all(Tenant(id=t, name=str(t)) for t in (tenant, other))
    job = JobPost(title="Developer", company="Fixture", canonical_fingerprint=str(uuid4()))
    first = _create_match(db, job, owner)
    second = _create_match(db, job, peer)
    assert first.resume_fingerprint != second.resume_fingerprint
    provider = Mock(spec=["extract_structured_data"])
    provider.extract_structured_data.side_effect = [_result(n) for n in (71, 82, 93, 64)]
    judge = _judge(db, provider)
    scenarios = [(first, tenant, 71), (first, other, 82), (second, tenant, 93), (first, None, 64)]
    results = {}
    for match, workspace, score in scenarios:
        scope = {"owner_id": match.owner_id, "tenant_id": workspace}
        run = MatchSelectionRun(
            **scope, resume_fingerprint=match.resume_fingerprint, lifecycle_status="committed",
            is_current=True, ranking_mode_used="fit_first", ranking_config_version="1",
            stable_tie_break_key="id",
        )
        # A bad first item must not consume the one available evaluation slot.
        wrong = second if match is first else first
        run.items = [
            MatchSelectionItem(job_match_id=wrong.id, rank_position=1),
            MatchSelectionItem(job_match_id=match.id, rank_position=2),
        ]
        db.add(run)
        db.flush()
        assert judge.list_for_match(match.id, **scope) == []
        with patch("core.llm_evaluation_queue.enqueue_llm_evaluation") as enqueue:
            stats = judge.evaluate_selection_run(run.id, top_n=1, **scope)
            assert stats["attempted"] == stats["enqueued"] == 1
            enqueue.assert_called_once()
            assert enqueue.call_args.kwargs["owner_id"] == match.owner_id
            assert enqueue.call_args.kwargs["tenant_id"] == workspace
            evaluation_id = enqueue.call_args.args[0]
        with worker_database_context(user_id=match.owner_id, tenant_id=workspace):
            row = judge.resume_pending_evaluation(evaluation_id)
        assert row.llm_score == score
        results[score] = row.id
    assert len(set(results.values())) == len(scenarios)
    for match, workspace, score in scenarios:
        scope = {"owner_id": match.owner_id, "tenant_id": workspace}
        cached = judge.start_for_match(match.id, **scope)
        assert cached.reused and not cached.should_run
        assert cached.evaluation.id == results[score]
        assert [r.summary for r in judge.list_for_match(match.id, **scope)] == [f"Review {score}"]
        detail = MatchService(db).get_match_detail(str(match.id), **scope).match
        assert detail.llm_evaluation_id == str(results[score])
        assert detail.llm_score == score
    assert provider.extract_structured_data.call_count == len(scenarios)
    assert len({c.kwargs["text"] for c in provider.extract_structured_data.call_args_list}) == 1
    with pytest.raises(LookupError):
        judge.delete_evaluation(first.id, results[82], owner_id=owner, tenant_id=tenant)
    with pytest.raises(LookupError):
        judge.list_for_match(first.id, owner_id=peer, tenant_id=tenant)
    with pytest.raises(MatchNotFoundException):
        MatchService(db).get_match_detail(str(second.id), owner_id=owner, tenant_id=tenant)


@pytest.mark.parametrize("action", ["start", "generate", "worker"])
def test_replaced_match_recovers_scoped_evaluation(analysis_db: Session, action: str) -> None:
    db = analysis_db
    owner, tenant = uuid4(), uuid4()
    db.add(Tenant(id=tenant, name=str(tenant)))
    match = _create_match(db, JobPost(
        title="Developer", company="Fixture", canonical_fingerprint=str(uuid4()),
    ), owner)
    provider = Mock(spec=["extract_structured_data"])
    provider.extract_structured_data.return_value = _result(76)
    judge = _judge(db, provider)
    scope = {"owner_id": owner, "tenant_id": tenant}
    create = judge.start_for_match if action == "worker" else judge.generate_for_match
    old_id = create(match.id, **scope).evaluation.id
    replacement = JobMatch(
        owner_id=owner, job_post_id=match.job_post_id, resume_fingerprint=match.resume_fingerprint,
    )
    db.execute(delete(JobMatch).where(JobMatch.id == match.id))
    db.add(replacement)
    db.commit()
    if action == "worker":
        with worker_database_context(user_id=owner, tenant_id=tenant):
            assert judge.resume_pending_evaluation(old_id).id == old_id
    else:
        reuse = judge.start_for_match if action == "start" else judge.generate_for_match
        assert reuse(replacement.id, **scope).reused
    db.expire_all()
    assert [row.id for row in judge.list_for_match(replacement.id, **scope)] == [old_id]
    assert judge.list_for_match(replacement.id, owner_id=owner, tenant_id=None) == []
    provider.extract_structured_data.assert_called_once()


def test_tenant_catalogs_with_same_job_fingerprint_produce_separate_reviews(
    analysis_db: Session,
) -> None:
    db = analysis_db
    owner, tenant, other = uuid4(), uuid4(), uuid4()
    db.add_all(Tenant(id=t, name=str(t)) for t in (tenant, other))
    db.flush()
    jobs = [
        JobPost(title="Developer", company="Fixture", canonical_fingerprint="shared-job",
                description=description, tenant_id=workspace)
        for description, workspace in (("Python", tenant), ("Kotlin", other))
    ]
    db.add_all(jobs)
    first = _create_match(db, jobs[0], owner)
    second = JobMatch(
        owner_id=owner, tenant_id=other, job_post_id=jobs[1].id,
        resume_fingerprint=first.resume_fingerprint,
    )
    db.add(second)
    db.flush()

    def review(*, text: str, **_: object) -> dict[str, object]:
        data = json.loads(text)
        return _result(91 if data["job"]["description"] in data["resume"]["skills"] else 42)

    provider = Mock(spec=["extract_structured_data"])
    provider.extract_structured_data.side_effect = review
    judge = _judge(db, provider)
    for match, workspace, wrong, expected in ((first, tenant, other, 91), (second, other, tenant, 42)):
        scope = {"owner_id": owner, "tenant_id": workspace}
        with pytest.raises(LookupError):
            judge.start_for_match(match.id, owner_id=owner, tenant_id=wrong)
        result = judge.generate_for_match(match.id, **scope)
        assert not result.reused and result.evaluation.llm_score == expected
        assert MatchService(db).get_match_detail(str(match.id), **scope).match.llm_score == expected
    assert provider.extract_structured_data.call_count == 2


def test_foreign_requirement_link_hidden_from_judge_and_detail(analysis_db: Session) -> None:
    db = analysis_db
    owner, tenant, foreign = uuid4(), uuid4(), uuid4()
    db.add_all(Tenant(id=t, name=str(t)) for t in (tenant, foreign))
    db.flush()
    job = JobPost(title="Local", company="Fixture", tenant_id=tenant, canonical_fingerprint=str(uuid4()))
    other = JobPost(title="Other", company="Fixture", tenant_id=foreign, canonical_fingerprint=str(uuid4()))
    db.add(other)
    match = _create_match(db, job, owner)
    req = JobRequirementUnit(job_post_id=other.id, req_type="required", text="Foreign requirement")
    db.add(req)
    db.flush()
    db.add(JobMatchRequirement(
        job_match_id=match.id, job_requirement_unit_id=req.id, req_type="required",
        evidence_text="Evidence", similarity_score=0.8,
    ))
    db.flush()
    scope = {"owner_id": owner, "tenant_id": tenant}
    payload = _judge(db, Mock()).build_judge_input(match, **scope).provider_payload
    assert "Foreign requirement" not in str(payload)
    assert MatchService(db).get_match_detail(str(match.id), **scope).requirements == []
    with pytest.raises(LookupError):
        _judge(db, Mock()).list_for_match(match.id, owner_id=owner, tenant_id=foreign)


@pytest.mark.parametrize("mismatch", ["job_post_id", "resume_fingerprint"])
def test_inconsistent_evaluation_links_are_not_visible_or_mutable(
    analysis_db: Session, mismatch: str,
) -> None:
    db = analysis_db
    owner, tenant, foreign = uuid4(), uuid4(), uuid4()
    db.add_all(Tenant(id=t, name=str(t)) for t in (tenant, foreign))
    db.flush()
    job = JobPost(title="Local", company="Fixture", tenant_id=tenant, canonical_fingerprint=str(uuid4()))
    other = JobPost(title="Other", company="Fixture", tenant_id=foreign, canonical_fingerprint=str(uuid4()))
    db.add(other)
    match = _create_match(db, job, owner)
    provider = Mock(spec=["extract_structured_data"])
    provider.extract_structured_data.return_value = _result(85)
    judge = _judge(db, provider)
    scope = {"owner_id": owner, "tenant_id": tenant}
    row = judge.generate_for_match(match.id, **scope).evaluation
    setattr(row, mismatch, other.id if mismatch == "job_post_id" else "wrong-resume")
    db.commit()

    assert judge.list_for_match(match.id, **scope) == []
    reader = MatchService(db)
    assert reader.get_match_detail(str(match.id), **scope).match.llm_evaluation_id is None
    candidate = SimpleNamespace(id=match.id, llm_evaluation=None)
    reader._attach_latest_evaluations([candidate], **scope)
    assert candidate.llm_evaluation is None
    with pytest.raises(LookupError):
        judge.delete_evaluation(match.id, row.id, **scope)
    with pytest.raises(LookupError):
        judge.retry_evaluation(match.id, row.id, **scope)
