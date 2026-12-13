from __future__ import annotations

from dataclasses import asdict
from typing import Any, Iterable, Optional

from sqlalchemy import Select, func, select, update
from sqlalchemy.orm import contains_eager

from core.match_selection.contracts import (
    MatchSelectionItemSnapshot,
    MatchSelectionPolicySnapshot,
)
from database.models import SYSTEM_OWNER_ID, JobMatch, JobPost, MatchSelectionItem, MatchSelectionRun
from database.repositories.base import BaseRepository
from database.repositories.match import match_visibility_clause

_TENANT_ID_UNSET = object()


def _visible_selection_items(selection_run_id: Any, *columns: Any) -> Select:
    """Require the same identity and catalog for items and aggregate counts."""
    return (
        select(*columns)
        .select_from(MatchSelectionItem)
        .join(MatchSelectionItem.selection_run)
        .join(MatchSelectionItem.job_match)
        .join(JobMatch.job_post)
        .where(
            MatchSelectionItem.selection_run_id == selection_run_id,
            JobMatch.owner_id == MatchSelectionRun.owner_id,
            JobMatch.resume_fingerprint == MatchSelectionRun.resume_fingerprint,
            match_visibility_clause(MatchSelectionRun.tenant_id),
        )
    )


class MatchSelectionRepository(BaseRepository):
    def get_current_run_for_resume(
        self,
        resume_fingerprint: str,
        *,
        tenant_id: Any = None,
        owner_id: Any = SYSTEM_OWNER_ID,
    ) -> Optional[MatchSelectionRun]:
        stmt = (
            select(MatchSelectionRun)
            .where(
                MatchSelectionRun.owner_id == owner_id,
                MatchSelectionRun.resume_fingerprint == resume_fingerprint,
                MatchSelectionRun.lifecycle_status == "committed",
                MatchSelectionRun.is_current.is_(True),
            )
            .order_by(MatchSelectionRun.created_at.desc())
            .limit(1)
        )
        if tenant_id is not _TENANT_ID_UNSET:
            stmt = stmt.where(MatchSelectionRun.tenant_id == tenant_id)
        return self.db.execute(stmt).scalar_one_or_none()

    def get_latest_current_run_for_owner(
        self,
        owner_id: Any,
        *,
        tenant_id: Any = _TENANT_ID_UNSET,
    ) -> Optional[MatchSelectionRun]:
        stmt = (
            select(MatchSelectionRun)
            .where(
                MatchSelectionRun.owner_id == owner_id,
                MatchSelectionRun.lifecycle_status == "committed",
                MatchSelectionRun.is_current.is_(True),
            )
            .order_by(MatchSelectionRun.created_at.desc())
            .limit(1)
        )
        if tenant_id is not _TENANT_ID_UNSET:
            stmt = stmt.where(MatchSelectionRun.tenant_id == tenant_id)
        return self.db.execute(stmt).scalar_one_or_none()

    def get_committed_run_for_task(
        self,
        *,
        owner_id: Any,
        resume_fingerprint: str,
        task_id: str,
        tenant_id: Any = _TENANT_ID_UNSET,
    ) -> Optional[MatchSelectionRun]:
        stmt = (
            select(MatchSelectionRun)
            .where(
                MatchSelectionRun.owner_id == owner_id,
                MatchSelectionRun.resume_fingerprint == resume_fingerprint,
                MatchSelectionRun.task_id == task_id,
                MatchSelectionRun.lifecycle_status == "committed",
            )
            .order_by(MatchSelectionRun.created_at.desc())
            .limit(1)
        )
        if tenant_id is not _TENANT_ID_UNSET:
            stmt = stmt.where(MatchSelectionRun.tenant_id == tenant_id)
        return self.db.execute(stmt).scalar_one_or_none()

    def get_items_for_run(
        self,
        selection_run_id: Any,
        *,
        tier: Optional[str] = "primary",
        tenant_id: Any = _TENANT_ID_UNSET,
    ) -> list[MatchSelectionItem]:
        """Fetch selection items for a run.

        `tier='primary'` (default) returns only primary-tier items, matching
        the canonical "selection" semantics. `tier='all'` returns every
        persisted item (primary + excluded) so callers can surface below-floor
        context. `tier=None` is a legacy alias for 'all' kept for tests.
        """
        stmt = (
            _visible_selection_items(selection_run_id, MatchSelectionItem)
            .options(
                contains_eager(MatchSelectionItem.job_match).contains_eager(JobMatch.job_post)
                .defer(JobPost.summary_embedding)
            )
            .order_by(MatchSelectionItem.rank_position.asc())
        )
        if tier == "primary":
            stmt = stmt.where(MatchSelectionItem.selection_tier == "primary")
        if tenant_id is not _TENANT_ID_UNSET:
            stmt = stmt.where(MatchSelectionRun.tenant_id == tenant_id)
        return list(self.db.execute(stmt).scalars().all())

    def count_items_for_run_by_tier(
        self,
        selection_run_id: Any,
    ) -> dict[str, int]:
        """Return {'primary': N, 'excluded': M} for the run."""
        stmt = (
            _visible_selection_items(selection_run_id, MatchSelectionItem.selection_tier, func.count())
            .group_by(MatchSelectionItem.selection_tier)
        )
        return {row[0]: int(row[1]) for row in self.db.execute(stmt).all()}

    def count_excluded_items_by_reason(
        self,
        selection_run_id: Any,
    ) -> dict[str, int]:
        """Return {'below_min_fit': N, 'beyond_top_k': M, ...} for excluded items."""
        stmt = (
            _visible_selection_items(selection_run_id, MatchSelectionItem.excluded_reason, func.count())
            .where(MatchSelectionItem.selection_tier == "excluded")
            .group_by(MatchSelectionItem.excluded_reason)
        )
        return {
            (row[0] or "unknown"): int(row[1])
            for row in self.db.execute(stmt).all()
        }

    def publish_selection_run(
        self,
        *,
        owner_id: Any,
        resume_fingerprint: str,
        policy_snapshot: MatchSelectionPolicySnapshot,
        item_snapshots: Iterable[MatchSelectionItemSnapshot],
        job_match_ids_by_job_id: dict[str, str],
        task_id: Optional[str] = None,
        tenant_id: Any | None = None,
    ) -> MatchSelectionRun:
        if task_id:
            existing_for_task = self.get_committed_run_for_task(
                owner_id=owner_id,
                resume_fingerprint=resume_fingerprint,
                task_id=task_id,
                tenant_id=tenant_id,
            )
            if existing_for_task is not None:
                return existing_for_task

        run = MatchSelectionRun(
            owner_id=owner_id,
            tenant_id=tenant_id,
            resume_fingerprint=resume_fingerprint,
            task_id=task_id,
            lifecycle_status="pending",
            is_current=False,
            policy_snapshot_json=asdict(policy_snapshot),
            ranking_mode_used=policy_snapshot.ranking_mode_used,
            ranking_config_version=policy_snapshot.ranking_config_version,
            stable_tie_break_key=policy_snapshot.stable_tie_break_key,
            fit_floor_used=policy_snapshot.fit_floor_used,
            notification_fit_floor_used=policy_snapshot.notification_fit_floor_used,
            top_k_used=policy_snapshot.top_k_used,
            candidate_pool_size=policy_snapshot.candidate_pool_size,
            selected_count=policy_snapshot.selected_count,
            alert_candidate_count=policy_snapshot.alert_candidate_count,
            resume_resolution_reason=policy_snapshot.resume_resolution_reason,
        )
        self.db.add(run)
        self.db.flush()

        for item in item_snapshots:
            job_match_id = job_match_ids_by_job_id.get(item.job_id)
            if not job_match_id:
                raise ValueError(f"Missing saved job_match_id for job {item.job_id}")
            self.db.add(
                MatchSelectionItem(
                    selection_run_id=run.id,
                    job_match_id=job_match_id,
                    rank_position=item.rank_position,
                    fit_score_at_selection=item.fit_score_at_selection,
                    preference_score_at_selection=item.preference_score_at_selection,
                    job_similarity_at_selection=item.job_similarity_at_selection,
                    required_coverage_at_selection=item.required_coverage_at_selection,
                    alert_eligible=item.alert_eligible,
                    dominant_reason_code=item.dominant_reason_code,
                    explanation_label=item.explanation_label,
                    ranking_snapshot=item.ranking_snapshot,
                    selection_tier=getattr(item, "selection_tier", "primary"),
                    excluded_reason=getattr(item, "excluded_reason", None),
                )
            )

        self.db.execute(
            update(MatchSelectionRun)
            .where(
                MatchSelectionRun.owner_id == owner_id,
                MatchSelectionRun.resume_fingerprint == resume_fingerprint,
                MatchSelectionRun.lifecycle_status == "committed",
                MatchSelectionRun.is_current.is_(True),
                MatchSelectionRun.id != run.id,
                MatchSelectionRun.tenant_id == tenant_id,
            )
            .values(is_current=False, lifecycle_status="superseded")
        )
        run.lifecycle_status = "committed"
        run.is_current = True
        self.db.flush()
        return run
