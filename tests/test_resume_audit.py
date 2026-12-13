"""Owner checks for resume writes using a database without row-level security."""

from collections.abc import Iterator
from unittest.mock import MagicMock
from uuid import uuid4

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from core.embedding_contract import current_embedding_space
from database.database import RLS_USER_INFO_KEY, worker_database_context
from database.models import (
    ResumeEvidenceUnitEmbedding,
    ResumeProcessingState,
    ResumeSectionEmbedding,
    StructuredResume,
)
from database.repositories.resume import ResumeRepository


@pytest.fixture
def repo() -> Iterator[ResumeRepository]:
    """Keep only the column names, independent of PostgreSQL defaults and pgvector."""
    engine = create_engine("sqlite://")
    with Session(engine) as session:
        for model in (StructuredResume, ResumeProcessingState, ResumeSectionEmbedding, ResumeEvidenceUnitEmbedding):
            fields = ", ".join(f'"{column.name}"' for column in model.__table__.columns)
            session.connection().exec_driver_sql(f'CREATE TABLE "{model.__tablename__}" ({fields})')
        yield ResumeRepository(session)
    engine.dispose()


def test_foreign_fingerprint_cannot_be_reassigned_or_reembedded(repo: ResumeRepository) -> None:
    owner, other = uuid4(), uuid4()
    execute = repo.db.connection().exec_driver_sql
    execute("INSERT INTO structured_resume (id, owner_id, resume_fingerprint) VALUES (?, ?, 'fp')",
            (uuid4().hex, owner.hex))
    execute("INSERT INTO resume_processing_state (resume_fingerprint, owner_id) VALUES ('fp', ?)",
            (owner.hex,))
    with pytest.raises(ValueError, match="owner mismatch"):
        repo.set_resume_processing_state("fp", "failed", owner_id=other)
    with pytest.raises(ValueError, match="owner mismatch"):
        repo.save_structured_resume("fp", {"name": "replacement"}, owner_id=other)
    with pytest.raises(ValueError, match="owner mismatch"):
        repo.save_resume_section_embeddings("fp", [{}], owner_id=other)
    with pytest.raises(ValueError, match="owner mismatch"):
        repo.save_evidence_unit_embeddings("fp", [{}], owner_id=other)
    assert not repo.db.dirty and not repo.db.new
    assert repo.get_structured_resume_by_fingerprint("fp").owner_id == owner
    assert repo.get_resume_processing_state("fp").owner_id == owner


def test_clear_embeddings_respects_owner_and_space(repo: ResumeRepository) -> None:
    owner, other = uuid4(), uuid4()
    space = current_embedding_space()
    execute = repo.db.connection().exec_driver_sql
    for table in ("resume_section_embedding", "resume_evidence_unit_embedding"):
        execute(
            f"INSERT INTO {table} (owner_id, resume_fingerprint, embedding_space) VALUES (?, 'fp', ?)",
            [(owner.hex, space), (other.hex, space), (owner.hex, "other-space")],
        )
    repo.save_resume_section_embeddings("fp", [], owner_id=owner)
    repo.save_evidence_unit_embeddings("fp", [], owner_id=owner)
    for table in ("resume_section_embedding", "resume_evidence_unit_embedding"):
        assert set(execute(f"SELECT owner_id, embedding_space FROM {table}")) == {
            (other.hex, space), (owner.hex, "other-space"),
        }


@pytest.mark.parametrize("explicit", [True, False])
def test_resume_update_uses_trusted_session_or_worker_identity(explicit: bool) -> None:
    owner, other = uuid4(), uuid4()
    db = MagicMock(info={RLS_USER_INFO_KEY: str(owner)} if explicit else {})
    db.execute.return_value.scalar_one_or_none.return_value = None
    repo = ResumeRepository(db)
    with worker_database_context(user_id=None if explicit else owner, tenant_id=None):
        with pytest.raises(ValueError, match="owner mismatch"):
            repo.save_structured_resume("fp", {}, owner_id=other)
        db.execute.assert_not_called()
        with pytest.raises(ValueError, match="upload not found"):
            repo.update_resume_upload(uuid4(), status="ready")
    statement = db.execute.call_args.args[0]
    assert "resume_upload.owner_id =" in str(statement)
    assert str(owner) in statement.compile().params.values()
