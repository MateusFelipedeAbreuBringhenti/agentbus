import sqlite3

from agentbus import __version__
from agentbus.app import create_test_app
from agentbus.database import Database, MIGRATIONS, MIGRATIONS_DIRECTORY


def test_v1_version_is_consistent() -> None:
    assert __version__ == "1.0.0"
    assert create_test_app(":memory:").version == __version__


def test_packaged_migrations_create_complete_v1_schema(tmp_path) -> None:
    expected = [
        "0001_initial.sql",
        "0002_approvals.sql",
        "0003_task_approval_wait_link.sql",
        "0004_authenticated_principals.sql",
        "0005_execution_provenance.sql",
    ]
    assert MIGRATIONS_DIRECTORY.parent.name == "agentbus"
    assert [path.name for _, path in MIGRATIONS] == expected
    assert all(path.is_file() for _, path in MIGRATIONS)

    database_path = tmp_path / "installed-v1.sqlite3"
    Database(database_path).migrate()
    with sqlite3.connect(database_path) as connection:
        assert connection.execute(
            "SELECT version FROM schema_migrations ORDER BY version"
        ).fetchall() == [(1,), (2,), (3,), (4,), (5,)]
        task_columns = {
            row[1] for row in connection.execute("PRAGMA table_info(tasks)")
        }
        event_columns = {
            row[1] for row in connection.execute("PRAGMA table_info(events)")
        }
    assert {"waiting_on_approval_id", "execution_id", "claim_policy_sha256"} <= task_columns
    assert "authenticated_principal_id" in event_columns
