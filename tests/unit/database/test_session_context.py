from unittest.mock import Mock

import pytest

from database.database import (
    ContextSession, _apply_database_context, _resolve_database_url, database_context,
    set_database_context,
)
from database.models import User


def test_explicit_global_scope_and_cleared_signature(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("JOBSCOUT_CLOUD_ACTIVATE_RLS", "false")
    connection = Mock()
    with database_context(user_id="ambient", tenant_id="workspace"), ContextSession() as session:
        set_database_context(session, user_id="explicit")
        _apply_database_context(connection, session)
        connection.execute.assert_called_once()
        assert connection.execute.call_args.args[1] == {
            "user_id": "explicit", "tenant_id": "", "signature": "",
        }
        session.add(User(email="test@example.test"))
        with pytest.raises(RuntimeError, match="fresh session"):
            set_database_context(session, user_id="another")


def test_invalid_rls_switch_cannot_disable_signing(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("JOBSCOUT_CLOUD_ACTIVATE_RLS", "treu")
    with ContextSession() as session, pytest.raises(RuntimeError, match="boolean"):
        _apply_database_context(Mock(), session)


def test_database_override_avoids_yaml_on_every_session(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("database.database.load_config_data", Mock(side_effect=AssertionError))
    for host in ["test-a", "test-b"]:
        monkeypatch.setenv("DATABASE_URL", "postgresql://" + host)
        assert _resolve_database_url() == "postgresql://" + host
