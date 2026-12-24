from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from fixtures.neon_fixtures import NeonEnv


def test_role_password_not_in_compute_log(neon_simple_env: NeonEnv):
    """
    A role change that succeeds leaves neither its password nor its statement in the compute's log.
    The computes here have no neon.console_url, so nothing is forwarded when the change commits.
    """
    env = neon_simple_env
    endpoint = env.endpoints.create_start("main")
    log_path = endpoint.endpoint_path() / "compute.log"

    with endpoint.cursor() as cur:
        cur.execute("CREATE ROLE quiet_one LOGIN PASSWORD 'sentinel-create-role'")
        cur.execute("ALTER ROLE quiet_one PASSWORD 'sentinel-alter-role'")
        cur.execute("CREATE USER quiet_two PASSWORD 'sentinel-create-user'")
        cur.execute("ALTER USER quiet_two PASSWORD 'sentinel-alter-user'")
        # As one query string, the whole of it is the statement of the COMMIT
        cur.execute("BEGIN; ALTER ROLE quiet_one PASSWORD 'sentinel-in-a-block'; COMMIT")
        cur.execute(
            "DO $$ BEGIN EXECUTE 'ALTER ROLE quiet_one PASSWORD ''sentinel-in-a-do'''; END $$"
        )
        # A session that logs more than the default
        cur.execute("SET log_min_messages = debug5")
        cur.execute("SET log_min_error_statement = log")
        cur.execute("ALTER ROLE quiet_one PASSWORD 'sentinel-logging-up'")
        cur.execute("RESET log_min_messages")
        cur.execute("RESET log_min_error_statement")

        # The log does take statements: a failed one is written with its text
        try:
            cur.execute("SELECT 'written-with-its-error', 1/0")
        except Exception as e:
            assert "division by zero" in str(e)

    endpoint.stop()
    log_text = log_path.read_text()

    assert "written-with-its-error" in log_text
    for word in ["sentinel-", "quiet_one", "quiet_two"]:
        lines = [line for line in log_text.splitlines() if word in line]
        assert lines == [], f"{word!r} is in the compute log"
