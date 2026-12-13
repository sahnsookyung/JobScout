from uuid import uuid4

import pytest
from sqlalchemy import create_engine, text

from database.schema_snapshot import capture


@pytest.mark.db
def test_not_null_is_recorded_once_and_checks_are_preserved(test_database: str) -> None:
    engine = create_engine(test_database)
    try:
        with engine.connect() as conn:
            table = f"snapshot_{uuid4().hex}"
            conn.execute(text(f"CREATE TABLE {table} (amount integer NOT NULL CHECK (amount > 0))"))
            snapshot = capture(conn)
            [column] = snapshot["tables"][table]["columns"]
            assert column["nullable"] is False
            [constraint] = [row for row in snapshot["constraints"] if row["table"] == table]
            assert constraint["type"] == "CHECK"
            assert "amount > 0" in constraint["definition"]
            conn.execute(text(f"ALTER TABLE {table} ALTER COLUMN amount DROP NOT NULL"))
            [column] = capture(conn)["tables"][table]["columns"]
            assert column["nullable"] is True
    finally:
        engine.dispose()
