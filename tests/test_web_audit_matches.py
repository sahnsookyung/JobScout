"""Run the web queries against mixed tenant rows without relying on PostgreSQL RLS."""

from types import SimpleNamespace
from unittest.mock import patch
from uuid import UUID, uuid4

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from database.models import JobMatch, JobPost, MatchSelectionItem, MatchSelectionRun, StructuredResume
from database.repositories.match_selection import MatchSelectionRepository
from web.backend.exceptions import MatchNotFoundException
from web.backend.services.match_query import MatchListReadService
from web.backend.services.match_service import MatchService
from web.backend.services.stats_service import (
    _count_items_for_run_by_tier,
    _preference_status_for_selection_run,
)


@pytest.mark.parametrize("tenant_id", [None, uuid4()])
def test_match_reads_and_mutations_enforce_owner_and_workspace(tenant_id: UUID | None) -> None:
    """Project the application tables onto SQLite so inconsistent links can be tested."""
    owner, other, run, foreign = uuid4(), uuid4(), uuid4(), uuid4()
    engine = create_engine("sqlite://")
    with Session(engine) as db:
        execute = db.connection().exec_driver_sql
        for model in (JobMatch, JobPost, MatchSelectionItem, MatchSelectionRun, StructuredResume):
            fields = ", ".join(f'"{column.name}"' for column in model.__table__.columns)
            execute(f'CREATE TABLE "{model.__tablename__}" ({fields})')
        tenant = tenant_id.hex if tenant_id else None
        execute("INSERT INTO structured_resume (owner_id, resume_fingerprint) VALUES (?, 'fp')", (owner.hex,))
        execute(
            "INSERT INTO match_selection_run (id, owner_id, tenant_id, resume_fingerprint) VALUES (?, ?, ?, 'fp')",
            (run.hex, owner.hex, tenant),
        )
        cases = [
            (other.hex, tenant, tenant, False),
            (owner.hex, foreign.hex, tenant, False),
            (owner.hex, tenant, foreign.hex, False),
            (owner.hex, None, None, True),
            (owner.hex, tenant, tenant, True),
            (owner.hex, tenant, None, True),
        ]
        service = MatchService(db)
        for position, (match_owner, match_tenant, job_tenant, visible) in enumerate(cases, 1):
            match_id, job_id = uuid4(), uuid4()
            execute("INSERT INTO job_post (id, tenant_id) VALUES (?, ?)", (job_id.hex, job_tenant))
            execute(
                "INSERT INTO job_match (id, owner_id, tenant_id, job_post_id, resume_fingerprint, ranking_snapshot) "
                "VALUES (?, ?, ?, ?, 'fp', ?)",
                (match_id.hex, match_owner, match_tenant, job_id.hex,
                 '{"preference_status":{"visible":true}}' if visible else '{"preference_status":{"visible":false}}'),
            )
            execute(
                "INSERT INTO match_selection_item (id, selection_run_id, job_match_id, rank_position, selection_tier) "
                "VALUES (?, ?, ?, ?, 'primary')",
                (uuid4().hex, run.hex, match_id.hex, position),
            )
            if visible:
                assert service._get_match_for_owner(match_id, owner_id=owner, tenant_id=tenant_id).id == match_id
            else:
                with pytest.raises(MatchNotFoundException):
                    service.toggle_hidden(match_id, owner_id=owner, tenant_id=tenant_id)

        repo = SimpleNamespace(db=db)
        selections = MatchSelectionRepository(db)
        assert len(selections.get_items_for_run(run, tenant_id=tenant_id)) == 3
        assert selections.count_items_for_run_by_tier(run) == {"primary": 3}
        assert _count_items_for_run_by_tier(repo, run, tenant_id=tenant_id) == {"primary": 3}
        assert _preference_status_for_selection_run(repo, run, tenant_id=tenant_id) == {"visible": True}
        with patch.object(service, "_llm_policy_metadata", return_value={}):
            page = MatchListReadService(service).load_cursor_page(
                SimpleNamespace(selection_run_id=run), owner_id=owner, tenant_id=tenant_id,
                status="all", min_fit=None, top_k=None, remote_only=False, show_hidden=True,
                tier="all", limit=10, cursor=None, include_llm=False, apply_llm_ordering=False,
                ranking_config=None,
            )
        assert page.total == len(page.candidates) == 3
