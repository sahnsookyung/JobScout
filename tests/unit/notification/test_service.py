#!/usr/bin/env python3
"""
Tests for the notification system.
Covers: channels, deduplication tracker, service integration,
        rate limiting, and task processing.
"""

import os
import uuid
import time
import json
import pytest
import inspect
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import Mock, patch, MagicMock

from notification import (
    EmailChannel, DiscordChannel, TelegramChannel,
    WebhookChannel, InAppChannel, NotificationChannelFactory, NotificationChannel,
    NotificationTrackerService, DefaultDeduplicationStrategy,
    AggressiveDeduplicationStrategy, NotificationEvent,
    NotificationService, NotificationPriority, RateLimitException,
    NotificationConfigurationError, TerminalNotificationError, TransientNotificationError,
)
from notification.runtime_config import clear_notification_runtime_config_cache
from notification.message_builder import (
    JobNotificationContent, JobInfo, MatchInfo, RequirementsInfo,
)


# ---------------------------------------------------------------------------
# Helpers & fixtures
# ---------------------------------------------------------------------------

def assert_valid_uuid(value: str) -> None:
    uuid.UUID(value)


def make_db_scope_mock(mock_scope):
    mock_session = Mock()
    ctx = MagicMock()
    ctx.__enter__ = Mock(return_value=mock_session)
    ctx.__exit__ = Mock(return_value=False)
    mock_scope.return_value = ctx
    return mock_session


def _make_task_patches(mock_scope, mock_tracker_class, mock_rl_class):
    """Wire up the three shared collaborators for process_notification_task tests."""
    make_db_scope_mock(mock_scope)
    mock_tracker = Mock()
    mock_tracker_class.return_value = mock_tracker
    mock_rl = Mock()
    mock_rl.get_wait_time.return_value = 0
    mock_rl.is_wait_exceeded.return_value = False
    mock_rl_class.return_value = mock_rl
    return mock_tracker, mock_rl


NOTIFICATION_DATA = {
    'channel_type': 'email',
    'recipient': 'test@example.com',
    'subject': 'Test',
    'body': 'Test body',
    'metadata': {},
    'user_id': 'user-123',
    'job_match_id': 'match-456',
    'event_type': 'new_match',
    'priority': 'normal',
    'allow_resend': True,
}

DISCORD_DATA = {**NOTIFICATION_DATA, 'channel_type': 'discord', 'recipient': 'webhook-url'}


@pytest.fixture(autouse=True)
def restore_env():
    original = dict(os.environ)
    clear_notification_runtime_config_cache()
    yield
    os.environ.clear()
    os.environ.update(original)
    clear_notification_runtime_config_cache()


@pytest.fixture
def mock_repo():
    repo = Mock()
    repo.db = Mock()
    return repo


@pytest.fixture
def tracker(mock_repo):
    return NotificationTrackerService(mock_repo)


@pytest.fixture
def job_content():
    return JobNotificationContent(
        job=JobInfo(
            title="Python Developer", company="TechCorp",
            location="San Francisco, CA", is_remote=True,
        ),
        match=MatchInfo(
            fit_score=80.0,
            required_coverage=0.85,
        ),
        requirements=RequirementsInfo(total=10, matched=8, key_matches=[]),
        apply_url='https://example.com/apply',
    )


# ---------------------------------------------------------------------------
# Email channel
# ---------------------------------------------------------------------------

class TestEmailChannel:

    def test_validation_fails_without_config(self):
        for key in ['SMTP_SERVER', 'SMTP_PORT', 'SMTP_USERNAME', 'SMTP_PASSWORD']:
            os.environ.pop(key, None)
        assert not EmailChannel().validate_config()

    def test_validation_passes_with_config(self):
        os.environ.update({
            'SMTP_SERVER': 'smtp.gmail.com', 'SMTP_PORT': '587',
            'SMTP_USERNAME': 'test@example.com', 'SMTP_PASSWORD': 'password',
        })
        assert EmailChannel().validate_config()

    def test_validation_passes_with_local_smtp_sink(self):
        os.environ.update({
            'SMTP_SERVER': 'localhost',
            'SMTP_PORT': '1025',
        })
        os.environ.pop('SMTP_USERNAME', None)
        os.environ.pop('SMTP_PASSWORD', None)
        assert EmailChannel().validate_config()

    def test_validation_fails_with_partial_smtp_auth(self):
        os.environ.update({
            'SMTP_SERVER': 'smtp.gmail.com',
            'SMTP_PORT': '587',
            'SMTP_USERNAME': 'test@example.com',
        })
        os.environ.pop('SMTP_PASSWORD', None)
        assert not EmailChannel().validate_config()

    @patch('notification.channels.smtplib.SMTP')
    def test_send_success(self, mock_smtp_class):
        mock_smtp = Mock()
        mock_smtp_class.return_value.__enter__ = Mock(return_value=mock_smtp)
        mock_smtp_class.return_value.__exit__ = Mock(return_value=False)
        os.environ.update({
            'SMTP_SERVER': 'smtp.gmail.com', 'SMTP_PORT': '587',
            'SMTP_USERNAME': 'test@example.com', 'SMTP_PASSWORD': 'password',
            'FROM_EMAIL': 'from@example.com',
        })

        result = EmailChannel().send(
            recipient='to@example.com', subject='Test Subject',
            body='Test Body', metadata={},
        )

        assert result is True
        mock_smtp.starttls.assert_called_once()
        mock_smtp.login.assert_called_once_with('test@example.com', 'password')
        mock_smtp.send_message.assert_called_once()

    @patch('notification.channels.smtplib.SMTP')
    def test_send_without_auth_or_tls(self, mock_smtp_class):
        mock_smtp = Mock()
        mock_smtp_class.return_value.__enter__ = Mock(return_value=mock_smtp)
        mock_smtp_class.return_value.__exit__ = Mock(return_value=False)
        os.environ.update({
            'SMTP_SERVER': 'localhost',
            'SMTP_PORT': '1025',
            'SMTP_USE_TLS': 'false',
        })
        os.environ.pop('SMTP_USERNAME', None)
        os.environ.pop('SMTP_PASSWORD', None)

        result = EmailChannel().send(
            recipient='to@example.com', subject='Test Subject',
            body='Test Body', metadata={},
        )

        assert result is True
        mock_smtp.starttls.assert_not_called()
        mock_smtp.login.assert_not_called()
        mock_smtp.send_message.assert_called_once()

    def test_send_without_config_raises_terminal_error(self):
        for key in ['SMTP_SERVER', 'SMTP_PORT', 'SMTP_USERNAME', 'SMTP_PASSWORD']:
            os.environ.pop(key, None)

        with pytest.raises(NotificationConfigurationError):
            EmailChannel().send(
                recipient='to@example.com', subject='Test', body='Body', metadata={}
            )

    @patch('notification.channels.smtplib.SMTP')
    @patch.object(EmailChannel, 'validate_config', return_value=True)
    def test_send_with_partial_auth_raises_terminal_error(self, mock_validate, mock_smtp_class):
        os.environ.update({
            'SMTP_SERVER': 'smtp.gmail.com',
            'SMTP_PORT': '587',
            'SMTP_USERNAME': 'test@example.com',
        })
        os.environ.pop('SMTP_PASSWORD', None)

        with pytest.raises(NotificationConfigurationError):
            EmailChannel().send(
                recipient='to@example.com', subject='Test Subject',
                body='Test Body', metadata={},
            )

        mock_smtp_class.assert_not_called()


# ---------------------------------------------------------------------------
# Discord channel
# ---------------------------------------------------------------------------

class TestDiscordChannel:

    @patch('notification.channels.requests.post')
    def test_send_success(self, mock_post):
        mock_post.return_value.raise_for_status = Mock()
        mock_post.return_value.status_code = 204

        with patch('notification.channels._validate_webhook_url', return_value=True):
            result = DiscordChannel().send(
                recipient='https://discord.com/api/webhooks/test',
                subject='Test Notification',
                body='This is a test message',
                metadata={
                    'discord_webhook_url': 'https://discord.com/api/webhooks/ignored',
                    'score': 85.5, 'company': 'TechCorp',
                },
            )

        assert result is True
        call_args = mock_post.call_args
        assert call_args[0][0] == 'https://discord.com/api/webhooks/test'
        payload = call_args[1]['json']
        assert 'embeds' in payload
        assert payload['embeds'][0]['title'] == 'Test Notification'

    def test_send_without_webhook_raises_configuration_error(self):
        os.environ.pop('DISCORD_WEBHOOK_URL', None)
        with pytest.raises(NotificationConfigurationError):
            DiscordChannel().send(
                recipient='', subject='Test', body='Body', metadata={}
            )

    @patch('notification.channels.requests.post')
    def test_send_network_failure_raises_transient_error(self, mock_post):
        mock_post.side_effect = Exception('Network error')
        with patch('notification.channels._validate_webhook_url', return_value=True):
            with pytest.raises(TransientNotificationError):
                DiscordChannel().send(
                    recipient='', subject='Test', body='Body',
                    metadata={'discord_webhook_url': 'https://test.com/webhook'},
                )

    @patch('notification.channels.requests.post')
    def test_rate_limit_429_raises_with_retry_after(self, mock_post):
        mock_post.return_value = Mock(
            status_code=429, headers={'Retry-After': '30'}
        )
        with patch('notification.channels._validate_webhook_url', return_value=True):
            with pytest.raises(RateLimitException) as exc_info:
                DiscordChannel().send(
                    recipient='https://discord.com/api/webhooks/test/test',
                    subject='Test',
                    body='Body',
                    metadata={'discord_webhook_url': 'https://test.com/webhook'},
                )
        assert exc_info.value.retry_after == 30

    @patch('notification.channels.requests.post')
    def test_rate_limit_429_defaults_to_60_when_no_header(self, mock_post):
        mock_post.return_value = Mock(status_code=429, headers={})
        with patch('notification.channels._validate_webhook_url', return_value=True):
            with pytest.raises(RateLimitException) as exc_info:
                DiscordChannel().send(
                    recipient='https://discord.com/api/webhooks/test/test',
                    subject='Test',
                    body='Body',
                    metadata={'discord_webhook_url': 'https://test.com/webhook'},
                )
        assert exc_info.value.retry_after == 60


# ---------------------------------------------------------------------------
# Telegram channel
# ---------------------------------------------------------------------------

class TestTelegramChannel:

    @patch('notification.channels.requests.post')
    def test_send_success(self, mock_post):
        mock_post.return_value = Mock(status_code=200)
        mock_post.return_value.json.return_value = {'ok': True}
        os.environ['TELEGRAM_BOT_TOKEN'] = 'test-token-123'

        result = TelegramChannel().send(
            recipient='@testchannel', subject='Job Alert',
            body='New match found!', metadata={},
        )

        assert result is True
        call_args = mock_post.call_args
        assert 'test-token-123' in call_args[0][0]
        assert call_args[1]['json']['chat_id'] == '@testchannel'
        assert call_args[1]['json']['parse_mode'] == 'HTML'

    def test_send_without_token_raises_terminal_error(self):
        os.environ.pop('TELEGRAM_BOT_TOKEN', None)
        with pytest.raises(NotificationConfigurationError):
            TelegramChannel().send(
                recipient='@channel', subject='Test', body='Body', metadata={}
            )

    @patch('notification.channels.requests.post')
    def test_api_4xx_raises_configuration_error(self, mock_post):
        mock_post.return_value = Mock(status_code=400, text='Bad Request')
        os.environ['TELEGRAM_BOT_TOKEN'] = 'test-token'
        with pytest.raises(NotificationConfigurationError):
            TelegramChannel().send(
                recipient='@channel', subject='Test', body='Body', metadata={}
            )

    @patch('notification.channels.requests.post')
    def test_api_5xx_raises_transient_error(self, mock_post):
        mock_post.return_value = Mock(status_code=503, text='Service Unavailable')
        os.environ['TELEGRAM_BOT_TOKEN'] = 'test-token'
        with pytest.raises(TransientNotificationError):
            TelegramChannel().send(
                recipient='@channel', subject='Test', body='Body', metadata={}
            )

    @patch('notification.channels.requests.post')
    def test_rate_limit_429_raises(self, mock_post):
        mock_post.return_value = Mock(
            status_code=429,
            headers={},
        )
        mock_post.return_value.json.return_value = {'parameters': {'retry_after': 45}}
        os.environ['TELEGRAM_BOT_TOKEN'] = 'test-token'

        with pytest.raises(RateLimitException) as exc_info:
            TelegramChannel().send(
                recipient='@testchannel', subject='Test', body='Body', metadata={}
            )
        assert exc_info.value.retry_after == 45


# ---------------------------------------------------------------------------
# Webhook channel
# ---------------------------------------------------------------------------

class TestWebhookChannel:

    @patch('notification.channels.requests.post')
    def test_send_json_body(self, mock_post):
        mock_post.return_value.raise_for_status = Mock()
        result = WebhookChannel().send(
            recipient='https://example.com/webhook', subject='',
            body=json.dumps({'event': 'test', 'data': 'value'}),
            metadata={'custom': 'header'},
        )
        assert result is True
        assert mock_post.call_args[1]['json'] == {'event': 'test', 'data': 'value'}

    @patch('notification.channels.requests.post')
    def test_send_plain_body_wrapped_in_json(self, mock_post):
        mock_post.return_value.raise_for_status = Mock()
        WebhookChannel().send(
            recipient='https://example.com/webhook', subject='Subject',
            body='Plain text message', metadata={},
        )
        payload = mock_post.call_args[1]['json']
        assert payload['subject'] == 'Subject'
        assert payload['body'] == 'Plain text message'


# ---------------------------------------------------------------------------
# Channel factory
# ---------------------------------------------------------------------------

class TestNotificationChannelFactory:

    def test_returns_email_channel(self):
        assert isinstance(NotificationChannelFactory.get_channel('email'), EmailChannel)

    def test_returns_discord_channel(self):
        assert isinstance(NotificationChannelFactory.get_channel('discord'), DiscordChannel)

    def test_returns_telegram_channel(self):
        assert isinstance(NotificationChannelFactory.get_channel('telegram'), TelegramChannel)

    def test_unknown_channel_raises(self):
        with pytest.raises(ValueError, match='Unknown channel type'):
            NotificationChannelFactory.get_channel('unknown')

    def test_list_channels_contains_expected(self):
        channels = NotificationChannelFactory.list_channels()
        assert 'email' in channels
        assert 'discord' in channels
        assert 'telegram' in channels
        assert 'slack' not in channels

    def test_register_non_channel_subclass_raises(self):
        class NotAChannel:
            @property
            def channel_type(self): return 'test'
            def send(self, *a, **kw): return True
            def validate_config(self): return True

        with pytest.raises(ValueError):
            NotificationChannelFactory.register_channel('test', NotAChannel)


# ---------------------------------------------------------------------------
# Notification tracker
# ---------------------------------------------------------------------------

class TestNotificationTracker:

    def test_dedup_hash_is_deterministic(self, tracker):
        h1 = tracker.generate_dedup_hash('user1', 'match1', 'new_match', 'email')
        h2 = tracker.generate_dedup_hash('user1', 'match1', 'new_match', 'email')
        assert h1 == h2
        assert len(h1) == 32

    def test_dedup_hash_differs_on_channel_and_user(self, tracker):
        base = tracker.generate_dedup_hash('user1', 'match1', 'new_match', 'email')
        diff_channel = tracker.generate_dedup_hash('user1', 'match1', 'new_match', 'discord')
        diff_user = tracker.generate_dedup_hash('user2', 'match1', 'new_match', 'email')
        assert base != diff_channel
        assert base != diff_user

    def test_content_hash_is_deterministic(self, tracker):
        h1 = tracker.generate_content_hash('Subject', 'Body', {'key': 'val'})
        h2 = tracker.generate_content_hash('Subject', 'Body', {'key': 'val'})
        h3 = tracker.generate_content_hash('Different', 'Body', {'key': 'val'})
        assert h1 == h2
        assert h1 != h3

    def test_default_strategy_allows_first_notification(self):
        strategy = DefaultDeduplicationStrategy()
        event = NotificationEvent(
            user_id='u1', job_match_id='m1', event_type='new_match',
            channel_type='email', content_hash='h1',
        )
        assert strategy.should_allow_notification(None, event) is True

    def test_default_strategy_blocks_exact_duplicate(self):
        strategy = DefaultDeduplicationStrategy()
        existing = Mock(
            content_hash='h1', last_sent_at=datetime.now(timezone.utc), allow_resend=False
        )
        event = NotificationEvent(
            user_id='u1', job_match_id='m1', event_type='new_match',
            channel_type='email', content_hash='h1',
        )
        assert strategy.should_allow_notification(existing, event) is False

    def test_default_strategy_allows_content_change(self):
        strategy = DefaultDeduplicationStrategy()
        existing = Mock(content_hash='h1', last_sent_at=datetime.now(timezone.utc))
        event = NotificationEvent(
            user_id='u1', job_match_id='m1', event_type='new_match',
            channel_type='email', content_hash='h2',
        )
        assert strategy.should_allow_notification(existing, event) is True

    def test_default_strategy_allows_resend_after_interval(self):
        strategy = DefaultDeduplicationStrategy(default_interval_hours=24)
        existing = Mock(
            content_hash='h1',
            last_sent_at=datetime.now(timezone.utc) - timedelta(hours=25),
            allow_resend=True,
            resend_interval_hours=24,
        )
        event = NotificationEvent(
            user_id='u1', job_match_id='m1', event_type='score_improved',
            channel_type='email', content_hash='h1',
        )
        assert strategy.should_allow_notification(existing, event) is True

    def test_aggressive_strategy_blocks_all_resends(self):
        strategy = AggressiveDeduplicationStrategy()
        existing = Mock(last_sent_at=datetime.now(timezone.utc) - timedelta(days=30))
        event = NotificationEvent(
            user_id='u1', job_match_id='m1', event_type='score_improved',
            channel_type='email',
        )
        assert strategy.should_allow_notification(existing, event) is False
        assert strategy.should_allow_notification(None, event) is True

    @patch('notification.tracker.NotificationTrackerService._get_existing_notification')
    def test_allows_new_event(self, mock_get, tracker):
        mock_get.return_value = None
        assert tracker.should_send_notification(
            user_id='u1', job_match_id='m1', event_type='new_match',
            channel_type='email', subject='Test', body='Body',
        ) is True

    @patch('notification.tracker.NotificationTrackerService._get_existing_notification')
    @patch.object(NotificationTrackerService, 'generate_content_hash')
    def test_blocks_duplicate(self, mock_hash, mock_get, tracker):
        mock_get.return_value = Mock(
            content_hash='existing_hash',
            last_sent_at=datetime.now(timezone.utc),
            allow_resend=False,
        )
        mock_hash.return_value = 'existing_hash'
        assert tracker.should_send_notification(
            user_id='u1', job_match_id='m1', event_type='new_match',
            channel_type='email', subject='Test', body='Body',
        ) is False


# ---------------------------------------------------------------------------
# NotificationService — basic integration
# ---------------------------------------------------------------------------

class TestNotificationService:

    @patch('notification.service.NotificationTrackerService')
    @patch('notification.service.Queue')
    @patch('notification.service.Redis')
    def test_send_queues_notification(
        self, mock_redis, mock_queue_class, mock_tracker_class, mock_repo
    ):
        mock_tracker = Mock()
        mock_tracker.should_send_notification.return_value = True
        mock_tracker_class.return_value = mock_tracker

        mock_job = Mock()
        mock_job.id = 'job-123'
        mock_queue = Mock()
        mock_queue.enqueue.return_value = mock_job
        mock_queue_class.return_value = mock_queue
        mock_redis.from_url.return_value.ping.return_value = True

        service = NotificationService(mock_repo)
        result = service.send_notification(
            channel_type='email', recipient='test@example.com',
            subject='Test', body='Body', user_id='user1',
            job_match_id='match1', event_type='new_match',
        )

        assert result is not None
        mock_queue.enqueue.assert_called_once()

    @patch('notification.service.NotificationTrackerService')
    def test_duplicate_suppressed_returns_none(self, mock_tracker_class, mock_repo):
        mock_tracker = Mock()
        mock_tracker.should_send_notification.return_value = False
        mock_tracker_class.return_value = mock_tracker

        service = NotificationService(mock_repo)
        result = service.send_notification(
            channel_type='email', recipient='test@example.com',
            subject='Test', body='Body', user_id='user1',
            job_match_id='match1', event_type='new_match',
        )

        assert result is None

    @patch('notification.service.NotificationService.send_notification')
    def test_notify_new_match_single_channel(self, mock_send, mock_repo, job_content):
        mock_send.return_value = 'notif-123'
        service = NotificationService(mock_repo)
        service.notify_new_match(
            user_id='user1', match_id='match1',
            content=job_content, channels=['email'],
        )

        mock_send.assert_called_once()
        kwargs = mock_send.call_args[1]
        assert kwargs['channel_type'] == 'email'
        assert kwargs['event_type'] == 'new_match_alert'
        assert 'Python Developer' in kwargs['subject']
        assert kwargs['resolve_user_settings'] is False

    @patch('notification.service.NotificationService.send_notification')
    def test_notify_new_match_multiple_channels(self, mock_send, mock_repo, job_content):
        mock_send.return_value = 'notif-123'
        os.environ['DISCORD_WEBHOOK_URL'] = 'https://discord.com/webhook'
        os.environ['TELEGRAM_BOT_TOKEN'] = 'test-token'

        service = NotificationService(mock_repo)
        results = service.notify_new_match(
            user_id='user1', match_id='match1', content=job_content,
            channels=['email', 'discord', 'telegram'],
        )

        assert mock_send.call_count == 3
        assert len(results) == 3

    @patch('notification.service.NotificationService.send_notification')
    def test_notify_new_match_resolves_user_settings_for_uuid_users(self, mock_send, mock_repo, job_content):
        mock_send.return_value = 'notif-123'
        service = NotificationService(mock_repo)

        service.notify_new_match(
            user_id=str(uuid.uuid4()),
            match_id='match1',
            content=job_content,
            channels=['email'],
        )

        assert mock_send.call_args[1]['resolve_user_settings'] is True

    @patch('notification.service.process_notification_task', return_value='notif-123')
    def test_send_notification_prefers_explicit_recipient(self, mock_process, mock_repo):
        service = NotificationService(
            mock_repo,
            use_async_queue=False,
            skip_dedup=True,
            channel_configs={'discord': {'recipient': 'https://config.example/hook'}},
        )

        result = service.send_notification(
            channel_type='discord',
            recipient='https://explicit.example/hook',
            subject='Test',
            body='Body',
            user_id='user1',
        )

        assert result == 'notif-123'
        assert mock_process.call_args[0][0]['recipient'] == 'https://explicit.example/hook'

    @patch('notification.service.process_notification_task', return_value='notif-123')
    def test_send_notification_uses_configured_recipient(self, mock_process, mock_repo):
        service = NotificationService(
            mock_repo,
            use_async_queue=False,
            skip_dedup=True,
            channel_configs={'discord': {'recipient': 'https://config.example/hook'}},
        )

        result = service.send_notification(
            channel_type='discord',
            recipient=None,
            subject='Test',
            body='Body',
            user_id='user1',
        )

        assert result == 'notif-123'
        assert mock_process.call_args[0][0]['recipient'] == 'https://config.example/hook'

    @patch('notification.service.process_notification_task', return_value='notif-123')
    def test_send_notification_adds_tenant_bound_matches_url_for_ats_digest(
        self,
        mock_process,
        mock_repo,
    ):
        service = NotificationService(
            mock_repo,
            base_url='https://sookyungahn.com/jobscout',
            use_async_queue=False,
            skip_dedup=True,
        )

        result = service.send_notification(
            channel_type='discord',
            recipient='https://discord.com/api/webhooks/123/token',
            subject='ATS digest',
            body='Body',
            user_id='user1',
            event_type='ats_sync_digest:integration-1',
            metadata={'tenant_id': '00000000-0000-4000-8000-000000000201'},
        )

        metadata = mock_process.call_args[0][0]['metadata']
        assert result == 'notif-123'
        assert metadata['matches_url'] == (
            'https://sookyungahn.com/jobscout/?tier=all&tenant_id=00000000-0000-4000-8000-000000000201'
        )

    @patch('notification.service.process_notification_task', return_value='notif-123')
    def test_send_notification_uses_object_configured_recipient(self, mock_process, mock_repo):
        service = NotificationService(
            mock_repo,
            use_async_queue=False,
            skip_dedup=True,
            channel_configs={'webhook': SimpleNamespace(recipient='https://config.example/webhook')},
        )

        result = service.send_notification(
            channel_type='webhook',
            recipient=None,
            subject='Test',
            body='Body',
            user_id='user1',
        )

        assert result == 'notif-123'
        assert mock_process.call_args[0][0]['recipient'] == 'https://config.example/webhook'

    @patch('notification.service.process_notification_task', return_value='notif-123')
    def test_send_notification_uses_runtime_config_recipient_when_explicit_missing(self, mock_process, mock_repo):
        runtime_config = SimpleNamespace(
            redis_url='redis://runtime:6379/9',
            base_url='https://runtime.example',
            rate_limit_max_wait_seconds=321,
            channels={'webhook': {'recipient': 'https://runtime.example/webhook'}},
        )

        with patch('notification.service.get_notification_runtime_config', return_value=runtime_config):
            service = NotificationService(
                mock_repo,
                use_async_queue=False,
                skip_dedup=True,
            )

        result = service.send_notification(
            channel_type='webhook',
            recipient=None,
            subject='Test',
            body='Body',
            user_id='user1',
        )

        assert result == 'notif-123'
        payload = mock_process.call_args[0][0]
        assert payload['recipient'] == 'https://runtime.example/webhook'
        assert payload['metadata']['user_id'] == 'user1'

    def test_constructor_uses_runtime_config_defaults(self, mock_repo):
        runtime_config = SimpleNamespace(
            redis_url='redis://runtime:6379/9',
            base_url='https://runtime.example',
            rate_limit_max_wait_seconds=321,
            channels={'discord': {'recipient': 'https://runtime.example/hook'}},
        )

        with patch('notification.service.get_notification_runtime_config', return_value=runtime_config):
            service = NotificationService(
                mock_repo,
                use_async_queue=False,
                skip_dedup=True,
            )

        assert service.redis_url == 'redis://runtime:6379/9'
        assert service.base_url == 'https://runtime.example'
        assert service.channel_configs['discord']['recipient'] == 'https://runtime.example/hook'

    def test_send_notification_raises_when_no_recipient_exists(self, mock_repo):
        runtime_config = SimpleNamespace(
            redis_url='redis://runtime:6379/9',
            base_url='https://runtime.example',
            rate_limit_max_wait_seconds=321,
            channels={},
        )

        with patch('notification.service.get_notification_runtime_config', return_value=runtime_config):
            service = NotificationService(
                mock_repo,
                use_async_queue=False,
                skip_dedup=True,
            )

        with pytest.raises(ValueError, match='No recipient configured'):
            service.send_notification(
                channel_type='discord',
                recipient=None,
                subject='Test',
                body='Body',
                user_id='user1',
            )

    @patch('notification.service.process_notification_task', return_value='notif-123')
    def test_send_notification_skip_dedup_bypasses_suppression(self, mock_process, mock_repo):
        service = NotificationService(mock_repo, use_async_queue=False)

        with patch('notification.service.db_session_scope') as mock_scope, \
             patch('notification.service.NotificationTrackerService') as mock_tracker_class:
            make_db_scope_mock(mock_scope)
            mock_tracker = Mock()
            mock_tracker.should_send_notification.return_value = False
            mock_tracker_class.return_value = mock_tracker

            result = service.send_notification(
                channel_type='email',
                recipient='user@example.com',
                subject='Test',
                body='Body',
                user_id='user1',
                skip_dedup=True,
            )

        assert result == 'notif-123'
        mock_process.assert_called_once()

    @patch('notification.service.NotificationService.send_notification')
    def test_notify_new_match_includes_task_id_metadata(self, mock_send, mock_repo, job_content):
        mock_send.return_value = 'notif-123'
        service = NotificationService(mock_repo)

        service.notify_new_match(
            user_id='user1',
            match_id='match1',
            content=job_content,
            channels=['discord'],
            task_id='task-123',
        )

        metadata = mock_send.call_args[1]['metadata']
        assert metadata['task_id'] == 'task-123'
        assert metadata['user_id'] == 'user1'
        assert metadata['matches_url'].endswith('/?tier=all')

    @patch('notification.service.NotificationService.send_notification')
    def test_notify_batch_complete_includes_task_id_metadata(self, mock_send, mock_repo):
        mock_send.return_value = 'notif-123'
        service = NotificationService(mock_repo, base_url='https://jobscout.example')

        service.notify_batch_complete(
            user_id='user1',
            total_matches=4,
            alert_eligible_matches=2,
            min_fit_for_alerts=70,
            channels=['email'],
            task_id='task-123',
        )

        kwargs = mock_send.call_args[1]
        assert kwargs['recipient'] is None
        assert kwargs['metadata']['task_id'] == 'task-123'
        assert kwargs['metadata']['user_id'] == 'user1'
        assert kwargs['metadata']['alert_eligible_matches'] == 2
        assert kwargs['metadata']['min_fit_for_alerts'] == 70
        assert kwargs['metadata']['matches_url'] == 'https://jobscout.example/?tier=all'
        assert 'https://jobscout.example/?tier=all' in kwargs['body']
        assert kwargs['allow_resend'] is True
        assert kwargs['resolve_user_settings'] is False

    def test_matches_url_includes_below_threshold_jobs(self, mock_repo):
        service = NotificationService(
            mock_repo,
            base_url='https://sookyungahn.com/jobscout',
            use_async_queue=False,
            skip_dedup=True,
        )

        assert service._matches_url() == 'https://sookyungahn.com/jobscout/?tier=all'
        assert (
            service._matches_url('00000000-0000-4000-8000-000000000201')
            == 'https://sookyungahn.com/jobscout/?tier=all&tenant_id=00000000-0000-4000-8000-000000000201'
        )

    @patch('notification.service.UserNotificationSettingsService')
    @patch('notification.service.db_session_scope')
    def test_get_user_notification_snapshot_delegates_to_fresh_settings_service(
        self,
        mock_db_scope,
        mock_settings_service,
        mock_repo,
    ):
        session = make_db_scope_mock(mock_db_scope)
        service = NotificationService(mock_repo, use_async_queue=False)
        expected_snapshot = Mock()
        user = Mock()
        user.id = uuid.uuid4()
        session.get.return_value = user
        mock_settings_service.return_value.get_settings_snapshot.return_value = expected_snapshot

        result = service.get_user_notification_snapshot(user)

        assert result is expected_snapshot
        session.get.assert_called_once()
        mock_settings_service.return_value.get_settings_snapshot.assert_called_once_with(user)

    @patch('notification.service.NotificationService.get_user_notification_snapshot')
    def test_get_enabled_channels_for_user_filters_undeliverable_channels(self, mock_get_snapshot, mock_repo):
        service = NotificationService(mock_repo, use_async_queue=False)
        user = Mock()
        mock_get_snapshot.return_value = SimpleNamespace(
            notifications_enabled=True,
            channels={
                'email': SimpleNamespace(enabled=True, available=True, configured=True),
                'discord': SimpleNamespace(enabled=True, available=False, configured=True),
                'telegram': SimpleNamespace(enabled=False, available=True, configured=True),
                'webhook': SimpleNamespace(enabled=True, available=True, configured=False),
                'in_app': SimpleNamespace(enabled=True, available=True, configured=True),
            },
        )

        result = service.get_enabled_channels_for_user(user)

        assert result == ['email', 'in_app']

    @patch('notification.service.NotificationService.get_user_notification_snapshot')
    def test_get_enabled_channels_for_user_returns_empty_when_notifications_disabled(self, mock_get_snapshot, mock_repo):
        service = NotificationService(mock_repo, use_async_queue=False)
        mock_get_snapshot.return_value = SimpleNamespace(
            notifications_enabled=False,
            channels={},
        )

        assert service.get_enabled_channels_for_user(Mock()) == []

    def test_should_resolve_user_settings_requires_uuid_identity(self):
        assert NotificationService._should_resolve_user_settings(str(uuid.uuid4())) is True
        assert NotificationService._should_resolve_user_settings('legacy-user') is False
        assert NotificationService._should_resolve_user_settings(None) is False

    def test_priority_enum_values(self):
        assert NotificationPriority.LOW.value == 'low'
        assert NotificationPriority.NORMAL.value == 'normal'
        assert NotificationPriority.HIGH.value == 'high'
        assert NotificationPriority.URGENT.value == 'urgent'

    @patch('notification.service.process_notification_task', return_value='sync-fallback-id')
    @patch('notification.service.NotificationTrackerService')
    @patch('notification.service.Queue')
    @patch('notification.service.Redis')
    def test_enqueue_failure_falls_back_to_sync(
        self, mock_redis, mock_queue_class, mock_tracker_class, mock_process, mock_repo
    ):
        """If queue.enqueue() fails at runtime, send_notification falls back to sync."""
        mock_redis.from_url.return_value.ping.return_value = True
        mock_queue = Mock()
        mock_queue.enqueue.side_effect = Exception("Redis connection lost")
        mock_queue_class.return_value = mock_queue
        mock_tracker_class.return_value = Mock()

        service = NotificationService(mock_repo, skip_dedup=True)
        assert service.async_mode is True  # started in async mode

        result = service.send_notification(
            channel_type='email', recipient='test@example.com',
            subject='Test', body='Body', user_id='user1',
        )

        assert result == 'sync-fallback-id'
        mock_process.assert_called_once()

    @patch('notification.service.process_notification_task')
    @patch('notification.service.db_session_scope')
    @patch('notification.service.JobRepository')
    @patch('notification.service.NotificationTrackerService')
    @patch('notification.service.Queue')
    @patch('notification.service.Redis')
    def test_enqueue_failure_records_dead_letter_without_sync_fallback_in_production(
        self,
        mock_redis,
        mock_queue_class,
        mock_tracker_class,
        mock_job_repo_class,
        mock_db_scope,
        mock_process,
        mock_repo,
    ):
        """Production queue enqueue failures are visible and do not bypass Redis with sync sends."""
        os.environ['JOBSCOUT_ENV'] = 'production'
        mock_redis.from_url.return_value.ping.return_value = True
        mock_queue = Mock()
        mock_queue.enqueue.side_effect = Exception("Redis connection lost")
        mock_queue_class.return_value = mock_queue
        mock_tracker = Mock()
        mock_tracker_class.return_value = mock_tracker
        mock_job_repo_class.return_value = mock_repo
        make_db_scope_mock(mock_db_scope)

        service = NotificationService(mock_repo, skip_dedup=True)
        result = service.send_notification(
            channel_type='email',
            recipient='test@example.com',
            subject='Test',
            body='Body',
            user_id='user1',
            job_match_id='match1',
            event_type='new_match',
        )

        assert result is None
        mock_process.assert_not_called()
        mock_tracker.record_notification.assert_called_once()
        kwargs = mock_tracker.record_notification.call_args.kwargs
        assert kwargs['success'] is False
        assert kwargs['failure_class'] == 'notification_enqueue_failed'
        assert kwargs['metadata']['delivery_state'] == 'enqueue_failed'
        assert kwargs['metadata']['retry_state'] == 'dead_letter'
        assert kwargs['metadata']['queue'] == 'notifications'


# ---------------------------------------------------------------------------
# NotificationService — queue status
# ---------------------------------------------------------------------------

class TestNotificationServiceGetQueueStatus:

    def _make_service(self, mock_redis_class, mock_queue_class, mock_tracker_class,
                      ping_side_effect=None, ping_return=True):
        mock_redis = Mock()
        if ping_side_effect:
            mock_redis.ping.side_effect = ping_side_effect
        else:
            mock_redis.ping.return_value = ping_return
        mock_queue = Mock()
        mock_queue.__len__ = Mock(return_value=5)
        mock_redis_class.from_url.return_value = mock_redis
        mock_queue_class.return_value = mock_queue
        mock_tracker_class.return_value = Mock()
        return NotificationService(repo=Mock(), use_async_queue=True), mock_redis, mock_queue

    @patch('notification.service.NotificationTrackerService')
    def test_sync_mode_returns_correct_status(self, mock_tracker_class):
        service = NotificationService(repo=Mock(), use_async_queue=False)
        result = service.get_queue_status()
        assert result['status'] == 'sync_mode'
        assert result['queue_length'] == 0

    def test_active_queue_returns_length_and_connected(self):
        with patch('notification.service.Redis') as mr, \
             patch('notification.service.Queue') as mq, \
             patch('notification.service.NotificationTrackerService') as mt, \
             patch('notification.service.FailedJobRegistry') as mock_failed_reg:
            mock_failed_reg.return_value.__len__ = Mock(return_value=3)
            service, _, _ = self._make_service(mr, mq, mt)
            result = service.get_queue_status()
            assert result['status'] == 'active'
            assert result['queue_length'] == 5
            assert result['failed_job_count'] == 3
            assert result['redis_connected'] is True

    def test_redis_error_during_status_check_returns_error(self):
        with patch('notification.service.Redis') as mr, \
             patch('notification.service.Queue') as mq, \
             patch('notification.service.NotificationTrackerService') as mt:
            service, _, _ = self._make_service(
                mr, mq, mt,
                ping_side_effect=[True, Exception("Connection refused")],
            )
            result = service.get_queue_status()
            assert result['status'] == 'error'
            assert 'error' in result


# ---------------------------------------------------------------------------
# SOLID principles
# ---------------------------------------------------------------------------

class TestSOLIDPrinciples:

    def test_all_channels_share_interface(self):
        for cls in [EmailChannel, DiscordChannel, TelegramChannel, WebhookChannel, InAppChannel]:
            ch = cls()
            assert hasattr(ch, 'channel_type')
            assert hasattr(ch, 'send')
            assert hasattr(ch, 'validate_config')
            params = list(inspect.signature(ch.send).parameters.keys())
            assert 'recipient' in params
            assert 'subject' in params
            assert 'body' in params

    def test_factory_requires_notification_channel_subclass(self):
        class NotAChannel:
            @property
            def channel_type(self): return 'x'
            def send(self, *a, **kw): return True
            def validate_config(self): return True

        with pytest.raises(ValueError):
            NotificationChannelFactory.register_channel('x', NotAChannel)

    def test_channel_interface_is_minimal(self):
        public_methods = [
            name for name, _ in inspect.getmembers(
                NotificationChannel, predicate=inspect.isfunction
            ) if not name.startswith('_')
        ]
        assert 'send' in public_methods
        assert 'validate_config' in public_methods

    def test_factory_channel_is_usable_as_interface(self):
        ch = NotificationChannelFactory.get_channel('email')
        assert hasattr(ch, 'send')
        assert hasattr(ch, 'channel_type')


# ---------------------------------------------------------------------------
# NotificationRateLimiter
# ---------------------------------------------------------------------------

class TestNotificationRateLimiter:

    def _limiter(self, max_wait=300):
        from notification.service import NotificationRateLimiter
        limiter = NotificationRateLimiter(max_wait_seconds=max_wait)
        return limiter

    def test_set_rate_limit_stores_correct_key_ttl_and_value(self):
        limiter = self._limiter()
        mock_redis = Mock()
        limiter._redis = mock_redis

        before = time.time()
        limiter.set_rate_limit("discord", 60)
        after = time.time()

        mock_redis.eval.assert_called_once()
        _, _, key, value, ttl = mock_redis.eval.call_args.args
        assert key == "notification:rate_limit:discord"
        assert ttl == 65  # retry_after + 5 buffer
        stored_until = float(value)
        assert before + 60 <= stored_until <= after + 60

    def test_get_wait_time_returns_zero_when_no_redis(self):
        limiter = self._limiter()
        with patch.object(limiter, '_get_redis', return_value=None):
            assert limiter.get_wait_time("discord") == 0

    def test_get_wait_time_returns_zero_when_no_key(self):
        limiter = self._limiter()
        limiter._redis = Mock()
        limiter._redis.get.return_value = None
        assert limiter.get_wait_time("discord") == 0

    def test_get_wait_time_returns_remaining_seconds(self):
        limiter = self._limiter()
        limiter._redis = Mock()
        limiter._redis.get.return_value = str(time.time() + 30)
        assert 25 < limiter.get_wait_time("discord") < 35

    def test_get_wait_time_returns_zero_when_expired(self):
        limiter = self._limiter()
        limiter._redis = Mock()
        limiter._redis.get.return_value = str(time.time() - 30)
        assert limiter.get_wait_time("discord") == 0

    def test_get_wait_time_capped_at_max_wait_seconds(self):
        limiter = self._limiter(max_wait=300)
        limiter._redis = Mock()
        limiter._redis.get.return_value = str(time.time() + 600)
        assert limiter.get_wait_time("discord") == 300

    def test_get_wait_time_handles_invalid_redis_value(self):
        limiter = self._limiter()
        limiter._redis = Mock()
        limiter._redis.get.return_value = "not_a_number"
        assert limiter.get_wait_time("discord") == 0

    def test_is_wait_exceeded_true_when_at_max(self):
        limiter = self._limiter(max_wait=300)
        limiter._redis = Mock()
        limiter._redis.get.return_value = str(time.time() + 600)
        assert limiter.is_wait_exceeded("discord") is True

    def test_is_wait_exceeded_false_when_below_max(self):
        limiter = self._limiter(max_wait=300)
        limiter._redis = Mock()
        limiter._redis.get.return_value = str(time.time() + 30)
        assert limiter.is_wait_exceeded("discord") is False

    def test_handles_redis_unavailable_gracefully(self):
        from notification.service import NotificationRateLimiter
        with patch('notification.service.Redis') as mock_redis_class:
            mock_redis_class.from_url.side_effect = Exception("Redis unavailable")
            limiter = NotificationRateLimiter()
            assert limiter.get_wait_time('discord') == 0
            limiter.set_rate_limit('discord', 30)  # must not raise

    def test_retry_after_capped_to_max_in_ttl(self):
        from notification.service import NotificationRateLimiter
        with patch('notification.service.Redis') as mock_redis_class:
            mock_redis = Mock()
            mock_redis_class.from_url.return_value = mock_redis
            limiter = NotificationRateLimiter(max_wait_seconds=300)
            retry_after = 600
            actual_wait = min(retry_after, 300)
            limiter.set_rate_limit('discord', actual_wait)
            expiry = mock_redis.eval.call_args.args[-1]
            assert expiry <= 305  # 300 + 5s buffer


# ---------------------------------------------------------------------------
# process_notification_task
# ---------------------------------------------------------------------------

class TestProcessNotificationTask:

    def test_successful_send_returns_valid_uuid(self):
        from notification.service import process_notification_task

        mock_channel = Mock()
        mock_channel.send.return_value = True

        with patch('notification.service.NotificationChannelFactory.get_channel',
                   return_value=mock_channel), \
             patch('notification.service.db_session_scope') as mock_scope, \
             patch('notification.service.NotificationTrackerService') as mock_tracker_class, \
             patch('notification.service.NotificationRateLimiter') as mock_rl_class:

            _make_task_patches(mock_scope, mock_tracker_class, mock_rl_class)
            result = process_notification_task(NOTIFICATION_DATA)

        assert_valid_uuid(result)
        mock_channel.send.assert_called_once()

    def test_rate_limit_reschedules_in_async_mode(self):
        """Rate limit in async mode: re-enqueues with delay, releases worker, no failure recorded."""
        from notification.service import process_notification_task

        mock_channel = Mock()
        mock_channel.send.side_effect = RateLimitException("Rate limited", retry_after=10)

        mock_job = Mock()
        mock_job.origin = 'notifications'
        mock_job.connection = Mock()

        with patch('notification.service.NotificationChannelFactory.get_channel',
                   return_value=mock_channel), \
             patch('notification.service.get_current_job', return_value=mock_job), \
             patch('notification.service.Queue') as mock_queue_class, \
             patch('notification.service.db_session_scope') as mock_scope, \
             patch('notification.service.NotificationTrackerService') as mock_tracker_class, \
             patch('notification.service.NotificationRateLimiter') as mock_rl_class, \
             patch('notification.service._record_notification_failure') as mock_record_fail:

            mock_queue = Mock()
            mock_queue_class.return_value = mock_queue
            _make_task_patches(mock_scope, mock_tracker_class, mock_rl_class)
            result = process_notification_task(DISCORD_DATA)

        assert_valid_uuid(result)
        mock_queue.enqueue_in.assert_called_once()
        mock_record_fail.assert_not_called()
        assert mock_channel.send.call_count == 1  # no retry within this job

        # Retry counter and origin_id propagated in rescheduled payload
        _, _, rescheduled_data = mock_queue.enqueue_in.call_args[0]
        assert rescheduled_data['rate_limit_retries'] == 1
        assert_valid_uuid(rescheduled_data['origin_notification_id'])

    def test_rate_limit_sync_fallback_records_failure(self):
        """Rate limit in sync mode (no current_job): records failure immediately."""
        from notification.service import process_notification_task

        mock_channel = Mock()
        mock_channel.send.side_effect = RateLimitException("Rate limited", retry_after=10)

        with patch('notification.service.NotificationChannelFactory.get_channel',
                   return_value=mock_channel), \
             patch('notification.service.db_session_scope') as mock_scope, \
             patch('notification.service.NotificationTrackerService') as mock_tracker_class, \
             patch('notification.service.NotificationRateLimiter') as mock_rl_class, \
             patch('notification.service._record_notification_failure') as mock_record_fail:

            _make_task_patches(mock_scope, mock_tracker_class, mock_rl_class)
            result = process_notification_task(DISCORD_DATA)  # no get_current_job mock → sync

        assert_valid_uuid(result)
        mock_record_fail.assert_called_once()

    def test_rate_limit_max_retries_exceeded_records_failure(self):
        """After max rate-limit reschedules, failure is recorded."""
        from notification.service import process_notification_task
        from notification.service import MAX_RATE_LIMIT_RETRIES

        mock_channel = Mock()
        mock_channel.send.side_effect = RateLimitException("Rate limited", retry_after=10)

        # Simulate a job that has already been rescheduled MAX_RATE_LIMIT_RETRIES times
        exhausted_data = {**DISCORD_DATA, 'rate_limit_retries': MAX_RATE_LIMIT_RETRIES}

        with patch('notification.service.NotificationChannelFactory.get_channel',
                   return_value=mock_channel), \
             patch('notification.service.db_session_scope') as mock_scope, \
             patch('notification.service.NotificationTrackerService') as mock_tracker_class, \
             patch('notification.service.NotificationRateLimiter') as mock_rl_class, \
             patch('notification.service._record_notification_failure') as mock_record_fail:

            _make_task_patches(mock_scope, mock_tracker_class, mock_rl_class)
            result = process_notification_task(exhausted_data)

        assert_valid_uuid(result)
        mock_record_fail.assert_called_once()
        _, _, error_msg = mock_record_fail.call_args[0]
        assert "Rate limit" in error_msg

    def test_general_exception_records_failure_and_returns_uuid(self):
        from notification.service import process_notification_task

        mock_channel = Mock()
        mock_channel.send.side_effect = Exception("Network error")

        with patch('notification.service.NotificationChannelFactory.get_channel',
                   return_value=mock_channel), \
             patch('notification.service.db_session_scope') as mock_scope, \
             patch('notification.service.NotificationTrackerService') as mock_tracker_class, \
             patch('notification.service.NotificationRateLimiter') as mock_rl_class, \
             patch('notification.service._record_notification_failure') as mock_record_fail:

            _make_task_patches(mock_scope, mock_tracker_class, mock_rl_class)
            result = process_notification_task(NOTIFICATION_DATA)

        assert_valid_uuid(result)
        mock_record_fail.assert_called_once()
        _, _, error_msg = mock_record_fail.call_args[0]
        assert "Network error" in error_msg

    def test_transient_exception_reschedules_in_async_mode(self):
        """Transient failure in async mode: re-enqueues with delay, releases worker, no failure recorded."""
        from notification.service import process_notification_task

        mock_channel = Mock()
        mock_channel.send.side_effect = TransientNotificationError(
            "Network error",
            failure_class="discord_transport",
        )

        mock_job = Mock()
        mock_job.origin = 'notifications'
        mock_job.connection = Mock()

        with patch('notification.service.NotificationChannelFactory.get_channel',
                   return_value=mock_channel), \
             patch('notification.service.get_current_job', return_value=mock_job), \
             patch('notification.service.Queue') as mock_queue_class, \
             patch('notification.service.db_session_scope') as mock_scope, \
             patch('notification.service.NotificationTrackerService') as mock_tracker_class, \
             patch('notification.service.NotificationRateLimiter') as mock_rl_class, \
             patch('notification.service._record_notification_failure') as mock_record_fail:

            mock_queue = Mock()
            mock_queue_class.return_value = mock_queue
            _make_task_patches(mock_scope, mock_tracker_class, mock_rl_class)
            result = process_notification_task(DISCORD_DATA)

        assert_valid_uuid(result)
        mock_queue.enqueue_in.assert_called_once()
        mock_record_fail.assert_not_called()
        assert mock_channel.send.call_count == 1  # no retry within this job

        # Retry counter and origin_id propagated in rescheduled payload
        _, _, rescheduled_data = mock_queue.enqueue_in.call_args[0]
        assert rescheduled_data['transient_retries'] == 1
        assert_valid_uuid(rescheduled_data['origin_notification_id'])

    def test_transient_exception_sync_fallback_records_failure(self):
        """Transient failure in sync mode (no current_job): records failure immediately, no re-enqueue."""
        from notification.service import process_notification_task

        mock_channel = Mock()
        mock_channel.send.side_effect = TransientNotificationError(
            "Network error",
            failure_class="discord_transport",
        )

        with patch('notification.service.NotificationChannelFactory.get_channel',
                   return_value=mock_channel), \
             patch('notification.service.db_session_scope') as mock_scope, \
             patch('notification.service.NotificationTrackerService') as mock_tracker_class, \
             patch('notification.service.NotificationRateLimiter') as mock_rl_class, \
             patch('notification.service._record_notification_failure') as mock_record_fail:

            _make_task_patches(mock_scope, mock_tracker_class, mock_rl_class)
            result = process_notification_task(DISCORD_DATA)  # no get_current_job mock → sync mode

        assert_valid_uuid(result)
        mock_record_fail.assert_called_once()
        assert mock_record_fail.call_args[1]['failure_class'] == 'discord_transport'

    def test_transient_exception_max_retries_records_failure(self):
        """After max transient reschedules, failure is recorded."""
        from notification.service import process_notification_task

        mock_channel = Mock()
        mock_channel.send.side_effect = TransientNotificationError(
            "Network error",
            failure_class="discord_transport",
        )

        # Simulate a job that has already been rescheduled 3 times (budget exhausted)
        exhausted_data = {**DISCORD_DATA, 'transient_retries': 3}

        with patch('notification.service.NotificationChannelFactory.get_channel',
                   return_value=mock_channel), \
             patch('notification.service.db_session_scope') as mock_scope, \
             patch('notification.service.NotificationTrackerService') as mock_tracker_class, \
             patch('notification.service.NotificationRateLimiter') as mock_rl_class, \
             patch('notification.service._record_notification_failure') as mock_record_fail:

            _make_task_patches(mock_scope, mock_tracker_class, mock_rl_class)
            result = process_notification_task(exhausted_data)

        assert_valid_uuid(result)
        mock_record_fail.assert_called_once()
        assert mock_record_fail.call_args.kwargs['failure_class'] == 'discord_transport'

    def test_preflight_rate_limit_async_reschedules_when_retries_available(self):
        """Async mode: pre-flight rate limit with budget remaining re-enqueues and returns."""
        from notification.service import process_notification_task

        mock_job = Mock()
        mock_job.origin = 'notifications'
        mock_job.connection = Mock()

        with patch('notification.service.db_session_scope') as mock_scope, \
             patch('notification.service.NotificationTrackerService') as mock_tracker_class, \
             patch('notification.service.NotificationRateLimiter') as mock_rl_class, \
             patch('notification.service.get_current_job', return_value=mock_job), \
             patch('notification.service.Queue') as mock_queue_class, \
             patch('notification.service._record_notification_failure') as mock_record_fail:

            mock_queue = Mock()
            mock_queue_class.return_value = mock_queue
            _, mock_rl = _make_task_patches(mock_scope, mock_tracker_class, mock_rl_class)
            mock_rl.get_wait_time.return_value = 45  # active rate limit
            result = process_notification_task(DISCORD_DATA)  # rate_limit_retries=0 < MAX

        assert_valid_uuid(result)
        mock_queue.enqueue_in.assert_called_once()
        mock_record_fail.assert_not_called()
        _, _, rescheduled_data = mock_queue.enqueue_in.call_args[0]
        assert rescheduled_data['rate_limit_retries'] == 1

    def test_preflight_rate_limit_async_exhausted_records_failure(self):
        """Async mode: pre-flight rate limit with retries exhausted records failure (no sleep, no enqueue)."""
        from notification.service import process_notification_task, MAX_RATE_LIMIT_RETRIES

        exhausted_data = {**DISCORD_DATA, 'rate_limit_retries': MAX_RATE_LIMIT_RETRIES}

        mock_job = Mock()
        mock_job.origin = 'notifications'
        mock_job.connection = Mock()

        with patch('notification.service.db_session_scope') as mock_scope, \
             patch('notification.service.NotificationTrackerService') as mock_tracker_class, \
             patch('notification.service.NotificationRateLimiter') as mock_rl_class, \
             patch('notification.service.get_current_job', return_value=mock_job), \
             patch('notification.service._record_notification_failure') as mock_record_fail:

            _, mock_rl = _make_task_patches(mock_scope, mock_tracker_class, mock_rl_class)
            mock_rl.get_wait_time.return_value = 45  # active rate limit
            result = process_notification_task(exhausted_data)

        assert_valid_uuid(result)
        mock_record_fail.assert_called_once()
        assert mock_record_fail.call_args[1]['failure_class'] == 'rate_limit_exhausted'

    def test_preflight_rate_limit_sync_too_long_records_failure(self):
        """Sync mode: pre-flight rate limit wait exceeding cap records failure immediately (no sleep)."""
        from notification.service import process_notification_task, SYNC_MODE_MAX_WAIT_SECONDS

        with patch('notification.service.db_session_scope') as mock_scope, \
             patch('notification.service.NotificationTrackerService') as mock_tracker_class, \
             patch('notification.service.NotificationRateLimiter') as mock_rl_class, \
             patch('notification.service.time.sleep') as mock_sleep, \
             patch('notification.service._record_notification_failure') as mock_record_fail:

            _, mock_rl = _make_task_patches(mock_scope, mock_tracker_class, mock_rl_class)
            mock_rl.get_wait_time.return_value = SYNC_MODE_MAX_WAIT_SECONDS + 1
            result = process_notification_task(DISCORD_DATA)  # no current_job → sync mode

        assert_valid_uuid(result)
        mock_sleep.assert_not_called()
        mock_record_fail.assert_called_once()
        assert mock_record_fail.call_args[1]['failure_class'] == 'rate_limit_sync_too_long'

    def test_active_rate_limit_sleeps_before_send(self):
        from notification.service import process_notification_task

        mock_channel = Mock()
        mock_channel.send.return_value = True

        with patch('notification.service.NotificationChannelFactory.get_channel',
                   return_value=mock_channel), \
             patch('notification.service.time.sleep') as mock_sleep, \
             patch('notification.service.db_session_scope') as mock_scope, \
             patch('notification.service.NotificationTrackerService') as mock_tracker_class, \
             patch('notification.service.NotificationRateLimiter') as mock_rl_class:

            _, mock_rl = _make_task_patches(
                mock_scope, mock_tracker_class, mock_rl_class
            )
            mock_rl.get_wait_time.return_value = 15
            result = process_notification_task(NOTIFICATION_DATA)

        assert_valid_uuid(result)
        mock_sleep.assert_called_with(15)

    def test_terminal_error_records_failure_and_re_raises(self):
        """Terminal failures are recorded in the DB and re-raised so RQ marks the job failed."""
        from notification.service import process_notification_task

        mock_channel = Mock()
        mock_channel.send.side_effect = TerminalNotificationError("SMTP not configured")

        with patch('notification.service.NotificationChannelFactory.get_channel',
                   return_value=mock_channel), \
             patch('notification.service.db_session_scope') as mock_scope, \
             patch('notification.service.NotificationTrackerService') as mock_tracker_class, \
             patch('notification.service.NotificationRateLimiter') as mock_rl_class, \
             patch('notification.service._record_notification_failure') as mock_record_fail:

            _make_task_patches(mock_scope, mock_tracker_class, mock_rl_class)
            with pytest.raises(TerminalNotificationError, match="SMTP not configured"):
                process_notification_task(NOTIFICATION_DATA)

        mock_record_fail.assert_called_once()
        _, _, error_msg = mock_record_fail.call_args[0]
        assert "SMTP not configured" in error_msg
        assert mock_record_fail.call_args[1]['failure_class'] == 'terminal'

    def test_process_notification_task_uses_runtime_rate_limit_config(self):
        from notification.service import process_notification_task

        mock_channel = Mock()
        mock_channel.send.return_value = True
        runtime_config = SimpleNamespace(
            redis_url='redis://runtime:6379/4',
            base_url='https://runtime.example',
            rate_limit_max_wait_seconds=123,
            channels={},
        )

        with patch('notification.service.get_notification_runtime_config', return_value=runtime_config), \
             patch('notification.service.NotificationChannelFactory.get_channel',
                   return_value=mock_channel), \
             patch('notification.service.db_session_scope') as mock_scope, \
             patch('notification.service.NotificationTrackerService') as mock_tracker_class, \
             patch('notification.service.NotificationRateLimiter') as mock_rl_class:

            _make_task_patches(mock_scope, mock_tracker_class, mock_rl_class)
            result = process_notification_task(NOTIFICATION_DATA)

        assert_valid_uuid(result)
        mock_rl_class.assert_called_once_with('redis://runtime:6379/4', 123)


# ---------------------------------------------------------------------------
# Notification service helpers
# ---------------------------------------------------------------------------

class TestNotificationServiceHelpers:

    def test_mark_settings_test_result_ignores_non_settings_events(self):
        from notification.service import _mark_settings_test_result

        with patch('notification.service.UserNotificationSettingsService') as mock_settings_service:
            _mark_settings_test_result({'event_type': 'manual_send'}, status='sent')

        mock_settings_service.assert_not_called()

    def test_mark_settings_test_result_ignores_invalid_user_ids(self):
        from notification.service import _mark_settings_test_result

        with patch('notification.service.UserNotificationSettingsService') as mock_settings_service:
            _mark_settings_test_result(
                {
                    'event_type': 'settings_test',
                    'user_id': 'legacy-user',
                    'channel_type': 'email',
                },
                status='failed',
            )

        mock_settings_service.assert_not_called()

    def test_mark_settings_test_result_swallows_persistence_errors(self):
        from notification.service import _mark_settings_test_result

        settings_service = Mock()
        settings_service.mark_test_result.side_effect = RuntimeError('db exploded')

        with patch('notification.service.db_session_scope') as mock_scope, \
             patch('notification.service.UserNotificationSettingsService', return_value=settings_service):
            make_db_scope_mock(mock_scope)

            _mark_settings_test_result(
                {
                    'event_type': 'settings_test',
                    'user_id': str(uuid.uuid4()),
                    'channel_type': 'email',
                },
                status='failed',
            )

        settings_service.mark_test_result.assert_called_once()

    def test_reschedule_notification_raises_on_enqueue_failure(self, caplog):
        """_reschedule_notification wraps enqueue errors in RuntimeError so callers can record failure."""
        from notification.service import _reschedule_notification

        mock_job = Mock()
        mock_job.origin = 'notifications'
        mock_job.connection = Mock()

        with patch("notification.service.Queue") as mock_queue_class, patch(
            "notification.service._record_notification_failure",
        ) as record:
            mock_queue_class.return_value.enqueue_in.side_effect = Exception("private connection details")
            with pytest.raises(RuntimeError, match="Reschedule failed") as caught:
                _reschedule_notification(dict(NOTIFICATION_DATA), 30, mock_job, "transient_failure")
        assert record.call_args.kwargs["failure_class"] == "notification_reschedule_failed"
        assert "private connection details" not in caplog.text + str(caught.value)


# ---------------------------------------------------------------------------
# _send_and_record_notification
# ---------------------------------------------------------------------------

class TestSendAndRecordNotification:

    def _make_patches(self, mock_scope, mock_tracker_class):
        make_db_scope_mock(mock_scope)
        mock_tracker = Mock()
        mock_tracker_class.return_value = mock_tracker
        return mock_tracker

    def test_successful_send_records_success_true(self):
        from notification.service import _send_and_record_notification

        mock_channel = Mock()
        mock_channel.send.return_value = True

        with patch('notification.service.NotificationChannelFactory.get_channel',
                   return_value=mock_channel), \
             patch('notification.service.db_session_scope') as mock_scope, \
             patch('notification.service.NotificationTrackerService') as mock_tracker_class:

            mock_tracker = self._make_patches(mock_scope, mock_tracker_class)
            result = _send_and_record_notification("notif-123", NOTIFICATION_DATA)

        assert result == "notif-123"
        kwargs = mock_tracker.record_notification.call_args[1]
        assert kwargs['success'] is True
        assert kwargs['error_message'] is None

    def test_failed_send_raises_transient_error(self):
        """channel.send() returning False enters the transient retry path, not a silent failure."""
        from notification.service import _send_and_record_notification
        from notification.exceptions import TransientNotificationError

        mock_channel = Mock()
        mock_channel.send.return_value = False

        with patch('notification.service.NotificationChannelFactory.get_channel',
                   return_value=mock_channel), \
             patch('notification.service.db_session_scope') as mock_scope, \
             patch('notification.service.NotificationTrackerService') as mock_tracker_class:

            mock_tracker = self._make_patches(mock_scope, mock_tracker_class)
            with pytest.raises(TransientNotificationError) as exc_info:
                _send_and_record_notification("notif-123", NOTIFICATION_DATA)

        assert exc_info.value.failure_class == "channel_send_failed"
        # No DB record written — TransientNotificationError propagates to process_notification_task
        mock_tracker.record_notification.assert_not_called()

    def test_settings_test_send_updates_terminal_status(self):
        from notification.service import _send_and_record_notification

        notification_data = {
            **NOTIFICATION_DATA,
            'event_type': 'settings_test',
            'user_id': str(uuid.uuid4()),
        }
        mock_channel = Mock()
        mock_channel.send.return_value = True

        with patch('notification.service.NotificationChannelFactory.get_channel',
                   return_value=mock_channel), \
             patch('notification.service.db_session_scope') as mock_scope, \
             patch('notification.service.NotificationTrackerService') as mock_tracker_class, \
             patch('notification.service._mark_settings_test_result') as mock_mark_result:

            mock_tracker = self._make_patches(mock_scope, mock_tracker_class)
            result = _send_and_record_notification("notif-123", notification_data)

        assert result == "notif-123"
        assert mock_tracker.record_notification.called
        mock_mark_result.assert_called_once_with(
            notification_data,
            status='sent',
            error_message=None,
        )

    def test_resolve_user_settings_requires_user_id(self):
        from notification.service import _send_and_record_notification

        notification_data = {
            **NOTIFICATION_DATA,
            'recipient': None,
            'user_id': None,
            'resolve_user_settings': True,
        }

        with pytest.raises(NotificationConfigurationError, match='user_id is required'):
            _send_and_record_notification('notif-123', notification_data)

    def test_resolve_user_settings_uses_resolved_target_and_metadata(self):
        from notification.service import _send_and_record_notification

        owner_id = str(uuid.uuid4())
        notification_data = {
            **NOTIFICATION_DATA,
            'recipient': None,
            'user_id': owner_id,
            'event_type': 'settings_test',
            'resolve_user_settings': True,
            'require_enabled_delivery': False,
            'metadata': {'existing': 'value'},
        }
        resolved_target = SimpleNamespace(
            recipient='resolved@example.com',
            settings_revision=9,
            masked_recipient='***@example.com',
        )
        mock_channel = Mock()
        mock_channel.send.return_value = True

        with patch('notification.service.NotificationChannelFactory.get_channel', return_value=mock_channel), \
             patch('notification.service.db_session_scope') as mock_scope, \
             patch('notification.service.NotificationTrackerService') as mock_tracker_class, \
             patch('notification.service.UserNotificationSettingsService') as mock_settings_service_class, \
             patch('notification.service._mark_settings_test_result') as mock_mark_result:

            mock_tracker = self._make_patches(mock_scope, mock_tracker_class)
            mock_settings_service_class.return_value.resolve_delivery_target.return_value = resolved_target
            result = _send_and_record_notification('notif-123', notification_data)

        assert result == 'notif-123'
        mock_channel.send.assert_called_once_with(
            'resolved@example.com',
            'Test',
            'Test body',
            {
                'existing': 'value',
                'settings_revision': 9,
                'resolved_recipient_masked': '***@example.com',
            },
        )
        record_kwargs = mock_tracker.record_notification.call_args[1]
        assert record_kwargs['recipient'] == 'resolved@example.com'
        assert record_kwargs['metadata']['settings_revision'] == 9
        mock_mark_result.assert_called_once_with(
            notification_data,
            status='sent',
            error_message=None,
        )

    def test_missing_resolved_recipient_raises_configuration_error(self):
        from notification.service import _send_and_record_notification

        notification_data = {
            **NOTIFICATION_DATA,
            'recipient': None,
            'channel_type': 'in_app',
        }

        with pytest.raises(NotificationConfigurationError, match='No recipient resolved'):
            _send_and_record_notification('notif-123', notification_data)


# ---------------------------------------------------------------------------
# _record_notification_failure
# ---------------------------------------------------------------------------

class TestRecordNotificationFailure:

    def test_records_failure_with_correct_error_message(self):
        from notification.service import _record_notification_failure

        with patch('notification.service.db_session_scope') as mock_scope, \
             patch('notification.service.NotificationTrackerService') as mock_tracker_class:

            make_db_scope_mock(mock_scope)
            mock_tracker = Mock()
            mock_tracker_class.return_value = mock_tracker

            _record_notification_failure("notif-123", NOTIFICATION_DATA, "Test error")

        kwargs = mock_tracker.record_notification.call_args[1]
        assert kwargs['success'] is False
        assert kwargs['error_message'] == "Test error"

    def test_settings_test_failure_updates_terminal_status(self):
        from notification.service import _record_notification_failure

        notification_data = {
            **NOTIFICATION_DATA,
            'event_type': 'settings_test',
            'user_id': str(uuid.uuid4()),
        }

        with patch('notification.service.db_session_scope') as mock_scope, \
             patch('notification.service.NotificationTrackerService') as mock_tracker_class, \
             patch('notification.service._mark_settings_test_result') as mock_mark_result:

            make_db_scope_mock(mock_scope)
            mock_tracker = Mock()
            mock_tracker_class.return_value = mock_tracker

            _record_notification_failure("notif-123", notification_data, "Test error")

        assert mock_tracker.record_notification.called
        mock_mark_result.assert_called_once_with(
            notification_data,
            status='failed',
            error_message='Test error',
        )

    def test_db_error_during_failure_recording_does_not_raise(self):
        from notification.service import _record_notification_failure

        with patch('notification.service.db_session_scope') as mock_scope:
            ctx = MagicMock()
            ctx.__enter__ = Mock(side_effect=Exception("DB error"))
            ctx.__exit__ = Mock(return_value=False)
            mock_scope.return_value = ctx

            # Must not raise
            _record_notification_failure("notif-123", NOTIFICATION_DATA, "Original error")


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
