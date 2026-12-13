"""Regression tests for scoped notification dispatch and delivery accounting."""

from contextlib import nullcontext
from types import SimpleNamespace
from unittest.mock import Mock, patch
from uuid import uuid4

import pytest
from sqlalchemy.dialects.postgresql import dialect

from notification import orchestrator, service
from notification.exceptions import TransientNotificationError
from notification.models import NotificationDeliveryPlan
from notification.tracker import NotificationTrackerService
from web.backend.services.notification_service import NotificationServiceWrapper


def test_selection_projection_binds_owner_tenant_and_resume() -> None:
    owner, tenant = str(uuid4()), str(uuid4())
    plan = NotificationDeliveryPlan(owner, ["email"], settings_snapshot=Mock(), tenant_id=tenant)
    repo = Mock()
    repo.db.execute.return_value = []
    with patch.object(orchestrator, "job_uow", return_value=nullcontext(repo)):
        orchestrator._load_persisted_notification_matches(
            str(uuid4()), delivery_plan=plan, resume_fingerprint="resume", tier="all",
        )
    query = repo.db.execute.call_args.args[0].compile(dialect=dialect())
    assert {owner, tenant, "resume", "committed"} <= set(query.params.values())
    assert "job_match.owner_id = match_selection_run.owner_id" in str(query)
    assert "job_match.resume_fingerprint = match_selection_run.resume_fingerprint" in str(query)
    assert "job_post.tenant_id" in str(query)
    assert "summary_embedding" not in str(query)


def test_batch_notification_passes_tenant_to_worker_and_link() -> None:
    tenant = str(uuid4())
    sender = service.NotificationService(Mock(), use_async_queue=False, skip_dedup=True)
    with patch.object(service, "process_notification_task", return_value="accepted") as process:
        sender.notify_batch_complete(str(uuid4()), 3, 1, 70, tenant_id=tenant)
    metadata = process.call_args.args[0]["metadata"]
    assert metadata["tenant_id"] == tenant
    assert f"tenant_id={tenant}" in metadata["matches_url"]


def test_delivery_hashes_separate_tenants_but_ignore_dispatch_metadata() -> None:
    tracker = NotificationTrackerService(Mock())
    args = ("user", None, "batch_complete", "email")
    assert tracker.generate_dedup_hash(*args, tenant_id="one") != tracker.generate_dedup_hash(
        *args, tenant_id="two",
    )
    metadata = {"tenant_id": "one", "task_id": "first"}
    delivered = {**metadata, "task_id": "retry", "settings_revision": 3,
                 "resolved_recipient_masked": "***"}
    assert tracker.generate_content_hash("subject", "body", metadata) == (
        tracker.generate_content_hash("subject", "body", delivered)
    )
    with patch.object(tracker, "_get_existing_notification", return_value=Mock(sent_successfully=False)):
        assert tracker.should_send_notification(*args, metadata=metadata)


def test_email_verification_does_not_persist_token() -> None:
    tracker = NotificationTrackerService(Mock())
    with patch.object(tracker, "_get_existing_notification", return_value=None):
        row = tracker.record_notification(
            "user", None, "email_override_verification", "email", "me@example.org",
            "Verify", "link#token=private", False, error_message="private",
            metadata={"token": "private"}, commit=False,
        )
    assert row.body is None
    assert "private" not in str(row.event_data)
    assert "private" not in row.error_message
    options = service._notification_queue_options({"event_type": "email_override_verification"})
    assert options["result_ttl"] == 0 and options["failure_ttl"] <= 1


def test_queue_unavailable_at_start_does_not_bypass_production_policy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("JOBSCOUT_ENV", "production")
    monkeypatch.delenv("JOBSCOUT_CLOUD_SYNC_NOTIFICATION_FALLBACK", raising=False)
    with patch.object(service.Redis, "from_url", side_effect=ConnectionError):
        sender = service.NotificationService(Mock(), skip_dedup=True)
    with (
        patch.object(sender, "_record_enqueue_failure") as failure,
        patch.object(service, "process_notification_task") as process,
    ):
        assert sender.send_notification("email", "to@example.org", "s", "b", "user") is None
    process.assert_not_called()
    failure.assert_called_once()


def test_sync_failure_cannot_mark_match_notified() -> None:
    sender = service.NotificationService(Mock(), use_async_queue=False, skip_dedup=True)
    with (
        patch.object(service, "NotificationRateLimiter") as limiter,
        patch.object(service, "_send_and_record_notification", side_effect=TransientNotificationError("offline")),
        patch.object(service, "db_session_scope"),
        patch.object(service, "NotificationTrackerService"),
    ):
        limiter.return_value.get_wait_time.return_value = 0
        assert sender.send_notification("email", "to@example.org", "s", "b", "user") is None


def test_unqueued_verification_does_not_commit_address() -> None:
    wrapper = NotificationServiceWrapper.__new__(NotificationServiceWrapper)
    wrapper.db = Mock()
    wrapper.repo = Mock()
    wrapper.repo.notification_settings.get_or_create_channel.return_value = SimpleNamespace(
        verification_sent_at=None, config_json={},
    )
    wrapper.notification_service = Mock(base_url="https://example.org")
    wrapper.notification_service.send_notification.return_value = None
    with pytest.raises(TransientNotificationError):
        wrapper.send_email_override_verification(
            SimpleNamespace(id=uuid4(), email="account@example.org"), "alerts@example.org",
        )
    wrapper.db.rollback.assert_called_once()
    wrapper.db.commit.assert_not_called()
