from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from fixtures.pg_version import PgVersion

if TYPE_CHECKING:
    from fixtures.neon_fixtures import NeonEnv


def test_createdb_copy_keeps_brin_range_map(neon_simple_env: NeonEnv):
    """
    A database made with CREATE DATABASE ... TEMPLATE answers queries through its BRIN indexes as the
    template does, also after its compute has restarted and the table has grown.

    The copy logs each page as it is (peat-postgres). Logged as a page of the standard layout, the range
    map, which lies between pd_lower and pd_upper, was left out. The summaries stayed in the index with
    nothing pointing at them, and when the map next needed a page they were moved and pointed at again,
    stale by then: queries missed rows.
    """
    env = neon_simple_env
    if env.pg_version < PgVersion.V18:
        pytest.skip(
            "14 copies a database's files; 15 to 17 run Neon's Postgres, which lacks the change"
        )

    endpoint = env.endpoints.create_start("main")
    with endpoint.cursor() as cur:
        cur.execute("CREATE DATABASE source")
    with endpoint.cursor(dbname="source") as cur:
        cur.execute("CREATE EXTENSION pageinspect")
        # Two rows to a page, so that a range of one page each makes many ranges of little data
        cur.execute(
            "CREATE TABLE t (a int, pad text) WITH (fillfactor = 10, autovacuum_enabled = false)"
        )
        cur.execute("INSERT INTO t SELECT g, repeat('x', 300) FROM generate_series(1, 1000) g")
        cur.execute("CREATE INDEX t_brin ON t USING brin (a) WITH (pages_per_range = 1)")
    with endpoint.cursor() as cur:
        cur.execute("CREATE DATABASE copy TEMPLATE source")

    # After the restart only what the copy logged of its pages is there
    endpoint.stop()
    endpoint.start()

    with endpoint.cursor(dbname="copy") as cur:
        # Rows change in ranges that the template had summarized
        cur.execute("UPDATE t SET a = a + 1000000 WHERE a <= 30")
        cur.execute("VACUUM t")

        # The table grows until the range map needs its second page
        cur.execute("INSERT INTO t SELECT g, repeat('x', 300) FROM generate_series(1001, 3000) g")
        cur.execute("VACUUM t")
        cur.execute("SELECT lastrevmappage FROM brin_metapage_info(get_raw_page('t_brin', 0))")
        row = cur.fetchone()
        assert row is not None and row[0] >= 2, "the range map did not grow"

        query = "SELECT count(*) FROM t WHERE a > 1000000"
        cur.execute("SET enable_indexscan = off")
        cur.execute("SET enable_bitmapscan = off")
        cur.execute(query)
        assert cur.fetchone() == (30,), "by reading the table"

        cur.execute("RESET enable_bitmapscan")
        cur.execute("SET enable_seqscan = off")
        cur.execute("EXPLAIN (COSTS OFF) " + query)
        assert "t_brin" in str(cur.fetchall())
        cur.execute(query)
        assert cur.fetchone() == (30,), "through the BRIN index"
