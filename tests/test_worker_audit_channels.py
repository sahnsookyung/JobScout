"""Delivery transports must not persist secrets from endpoints or providers."""

import ssl
import traceback
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
import requests

from notification import channels
from notification.exceptions import NotificationConfigurationError, TransientNotificationError
from notification.runtime_config import NotificationRuntimeConfig, NotificationSmtpRuntimeConfig
from notification.worker import _redact_redis_url


@pytest.fixture()
def transport(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    config = SimpleNamespace(
        dry_run=False,
        telegram_bot_token="test-only-token",
        smtp=SimpleNamespace(
            server="smtp.example.org", port=587, use_tls=True,
            username="", password="", from_email="noreply@example.org",
        ),
    )
    post = MagicMock()
    monkeypatch.setattr(channels, "get_notification_runtime_config", lambda: config)
    monkeypatch.setattr(channels.requests, "post", post)
    monkeypatch.setattr(channels.socket, "getaddrinfo", lambda *_: [(2, 1, 0, "", ("8.8.8.8", 0))])
    return post


@pytest.mark.parametrize("channel", [
    channels.WebhookChannel(), channels.DiscordChannel(), channels.TelegramChannel(),
])
def test_transport_exception_hides_private_details(
    transport: MagicMock, channel: channels.NotificationChannel,
) -> None:
    transport.side_effect = requests.ConnectionError("endpoint contains test-only-token")
    target = "https://example.org/test-only-token"
    with pytest.raises(TransientNotificationError) as error:
        channel.send(target, "Subject", "Body", {})
    assert "test-only-token" not in "".join(traceback.format_exception(error.value))
    assert transport.call_args.kwargs["allow_redirects"] is False


@pytest.mark.parametrize("channel", [
    channels.WebhookChannel(), channels.DiscordChannel(), channels.TelegramChannel(),
])
def test_redirects_are_refused_without_echoing_provider_response(
    transport: MagicMock, channel: channels.NotificationChannel,
) -> None:
    transport.return_value.status_code = 307
    transport.return_value.text = "test-only-token"
    with pytest.raises(NotificationConfigurationError) as error:
        channel.send("https://example.org/test-only-token", "Subject", "Body", {})
    assert "test-only-token" not in str(error.value)
    assert transport.call_args.kwargs["allow_redirects"] is False


def test_webhook_success_does_not_log_secret_path(
    transport: MagicMock, caplog: pytest.LogCaptureFixture,
) -> None:
    transport.return_value.status_code = 204
    with caplog.at_level("INFO", logger="notification.channels"):
        channels.WebhookChannel().send("https://example.org/test-only-token", "", "", {})
    assert "test-only-token" not in caplog.text


def test_smtp_requires_verified_tls_and_bounds_connection(
    transport: MagicMock, monkeypatch: pytest.MonkeyPatch,
) -> None:
    smtp = MagicMock()
    monkeypatch.setattr(channels.smtplib, "SMTP", smtp)
    channels.EmailChannel().send("recipient@example.org", "Subject", "Body", {})
    context = smtp.return_value.__enter__.return_value.starttls.call_args.kwargs["context"]
    assert context.verify_mode == ssl.CERT_REQUIRED
    assert context.check_hostname
    assert smtp.call_args.kwargs["timeout"] > 0


def test_plaintext_smtp_never_attempts_login(
    transport: MagicMock, monkeypatch: pytest.MonkeyPatch,
) -> None:
    smtp = MagicMock()
    monkeypatch.setattr(channels.smtplib, "SMTP", smtp)
    config = channels.get_notification_runtime_config().smtp
    config.use_tls = False
    config.username = "user"
    config.password = "private"
    channel = channels.EmailChannel()
    assert not channel.validate_config()
    with pytest.raises(NotificationConfigurationError):
        channel.send("recipient@example.org", "Subject", "Body", {})
    smtp.assert_not_called()


def test_notification_runtime_repr_omits_secrets() -> None:
    smtp = NotificationSmtpRuntimeConfig("smtp.example.org", 587, "private-user", "private-pw", True, None)
    config = NotificationRuntimeConfig(
        "redis://:private-pw@localhost", "https://example.org", 300, False, "private-token",
        smtp, {"webhook": {"recipient": "private-link"}},
    )
    assert "private" not in repr(smtp)
    assert "private" not in repr(config)


def test_channel_file_resolves_symlinks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    allowed = tmp_path / "allowed"
    allowed.mkdir()
    outside = tmp_path / "outside.py"
    outside.touch()
    channel = allowed / "channel.py"
    channel.symlink_to(outside)
    monkeypatch.setattr(channels, "ALLOWED_CHANNEL_DIRS", [str(allowed)])
    assert not channels._validate_channel_file_path(str(channel))


def test_redis_url_excludes_query_credentials_and_fragments() -> None:
    url = "rediss://example.org/0?password=secret&ssl_keyfile=secret#secret"
    assert _redact_redis_url(url) == "rediss://example.org/0"


def test_workspace_detail_links_are_scoped() -> None:
    metadata = {"base_url": "https://example.org", "tenant_id": "tenant-a"}
    assert channels._app_url("/matches/123", metadata).endswith("/matches/123?tenant_id=tenant-a")
    assert channels._matches_url(metadata).endswith("/?tier=all&tenant_id=tenant-a")
