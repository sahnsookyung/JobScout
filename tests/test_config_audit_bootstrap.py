"""Legacy adoption and stamped upgrades must apply every pending data migration."""

from unittest.mock import MagicMock, patch

import pytest
from sqlalchemy import create_engine, text

from database import bootstrap


def test_legacy_runs_all_numbered_migrations_before_stamp() -> None:
    conn = MagicMock()
    paths = bootstrap._numbered_migration_paths()
    applied = {
        "001_initial.py": "old",
        paths[0].name: bootstrap._migration_checksum(paths[0]),
    }
    with (
        patch.object(bootstrap.Base.metadata, "create_all"),
        patch.object(bootstrap, "_run_sql_migration") as run,
        patch.object(bootstrap, "_verify_bootstrapped_schema") as verify,
        patch.object(bootstrap, "_stamp_current_schema") as stamp,
    ):
        timeline = MagicMock()
        timeline.attach_mock(run, "run")
        timeline.attach_mock(verify, "verify")
        timeline.attach_mock(stamp, "stamp")
        assert bootstrap._adopt_legacy_schema_if_current(conn, applied)

    assert [call.args[1] for call in run.call_args_list] == paths[1:]
    assert [call[0] for call in timeline.mock_calls[-2:]] == ["verify", "stamp"]
    stamp.assert_called_once_with(conn)
    deleted = [call for call in conn.execute.call_args_list if "DELETE" in str(call.args[0])]
    assert len(deleted) == 1
    assert deleted[0].args[1] == [{"version": "001_initial.py"}]


def test_legacy_rejects_modified_numbered_migration() -> None:
    first = bootstrap._numbered_migration_paths()[0].name
    with (
        patch.object(bootstrap, "_upgrade_legacy_schema_to_current"),
        patch.object(bootstrap, "_stamp_current_schema") as stamp,
    ):
        for version in (first, "999_future.sql"):
            with pytest.raises(bootstrap.DatabaseSchemaError):
                bootstrap._adopt_legacy_schema_if_current(
                    MagicMock(), {"001_initial.py": "old", version: "invalid"}
                )
        stamp.assert_not_called()


@pytest.mark.parametrize("legacy", [True, False])
def test_verification_message_upgrade_redacts_only_secrets(legacy: bool) -> None:
    # This data-only SQL runs in an isolated database without any live credentials.
    engine = create_engine("sqlite://")
    applied = bootstrap._expected_schema_versions()
    migration = "106_redact_verification_messages.sql"
    del applied[migration]
    if legacy:
        del applied[bootstrap.CURRENT_SCHEMA_VERSION]
        applied["001_initial.py"] = "old"

    with (
        engine.begin() as conn,
        patch.object(bootstrap, "_upgrade_legacy_schema_to_current"),
        patch.object(bootstrap.Base.metadata, "create_all"),
        patch.object(bootstrap, "_verify_bootstrapped_schema"),
    ):
        conn.execute(text("CREATE TABLE schema_migrations (version TEXT PRIMARY KEY, checksum TEXT)"))
        for name, checksum in applied.items():
            bootstrap._record_migration(conn, version=name, checksum=checksum)
        conn.execute(text("CREATE TABLE notification_tracker (event_type TEXT, body TEXT)"))
        conn.execute(text("""
            INSERT INTO notification_tracker VALUES
                ('email_override_verification', 'private-link'),
                ('email_override_verification', NULL),
                ('job_match', 'normal-message')
        """))
        if legacy:
            assert bootstrap._adopt_legacy_schema_if_current(conn, applied)
        else:
            assert bootstrap._upgrade_stamped_schema_if_current(conn, applied) == [migration]

        history = bootstrap._applied_migrations(conn)
        assert history == bootstrap._expected_schema_versions()
        assert bootstrap._upgrade_stamped_schema_if_current(conn, history) == []
        assert conn.execute(text("SELECT body FROM notification_tracker WHERE body IS NOT NULL")).all() == [
            ("normal-message",)
        ]
        assert conn.scalar(text("SELECT count(*) FROM notification_tracker")) == 3
