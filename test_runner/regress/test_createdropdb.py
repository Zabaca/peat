from __future__ import annotations

import os
import pathlib

import pytest
from fixtures.log_helper import log
from fixtures.neon_fixtures import NeonEnv, check_restored_datadir_content
from fixtures.pg_version import PgVersion
from fixtures.utils import USE_LFC, query_scalar


#
# Test CREATE DATABASE when there have been relmapper changes
#
@pytest.mark.parametrize("strategy", ["file_copy", "wal_log"])
def test_createdb(neon_simple_env: NeonEnv, strategy: str):
    env = neon_simple_env
    if env.pg_version == PgVersion.V14 and strategy == "wal_log":
        pytest.skip("wal_log strategy not supported on PostgreSQL 14")

    endpoint = env.endpoints.create_start("main")

    with endpoint.cursor() as cur:
        # Cause a 'relmapper' change in the original branch
        cur.execute("VACUUM FULL pg_class")

        if env.pg_version == PgVersion.V14:
            cur.execute("CREATE DATABASE foodb")
        else:
            cur.execute(f"CREATE DATABASE foodb STRATEGY={strategy}")

        lsn = query_scalar(cur, "SELECT pg_current_wal_insert_lsn()")

    # Create a branch
    env.create_branch("test_createdb2", ancestor_branch_name="main", ancestor_start_lsn=lsn)
    endpoint2 = env.endpoints.create_start("test_createdb2")

    # Test that you can connect to the new database on both branches
    for db in (endpoint, endpoint2):
        with db.cursor(dbname="foodb") as cur:
            # Check database size in both branches
            cur.execute(
                """
                select pg_size_pretty(pg_database_size('foodb')),
                pg_size_pretty(
                sum(pg_relation_size(oid, 'main'))
                +sum(pg_relation_size(oid, 'vm'))
                +sum(pg_relation_size(oid, 'fsm'))
                ) FROM pg_class where relisshared is false
                """
            )
            res = cur.fetchone()
            assert res is not None
            # check that dbsize equals sum of all relation sizes, excluding shared ones
            # This is how we define dbsize in neon for now
            assert res[0] == res[1]


#
# Test that a database made with CREATE DATABASE ... TEMPLATE can itself be used as a
# template. Free space and visibility map pages that hold nothing are all zeros, and the
# copy writes them out like any other page. The compute WAL-logs them as it does, and must
# not put the record's LSN on them: a new page passes Postgres's page verification only if
# it is all zeros.
#
def test_createdb_from_a_copy_with_empty_map_pages(neon_simple_env: NeonEnv):
    env = neon_simple_env
    if env.pg_version == PgVersion.V14:
        pytest.skip("wal_log strategy not supported on PostgreSQL 14")

    config_lines = ["autovacuum=off", "shared_buffers=32MB"]
    if USE_LFC:
        # large enough that no page written here leaves the cache again
        config_lines += ["neon.max_file_cache_size=256MB", "neon.file_cache_size_limit=256MB"]
    endpoint = env.endpoints.create_start("main", config_lines=config_lines)

    def execute(dbname: str, *statements: str):
        with endpoint.cursor(dbname=dbname) as cur:
            for statement in statements:
                cur.execute(statement)

    def copy_database(source: str, target: str):
        execute("postgres", f"CREATE DATABASE {target} TEMPLATE {source} STRATEGY=wal_log")

    def map_pages(dbname: str) -> list[bytes]:
        pages = []
        with endpoint.cursor(dbname=dbname) as cur:
            for fork in ("fsm", "vm"):
                nblocks = query_scalar(cur, f"SELECT pg_relation_size('t', '{fork}') / 8192")
                for blkno in range(int(nblocks)):
                    cur.execute(f"SELECT get_raw_page('t', '{fork}', {blkno})")
                    pages.append(bytes(cur.fetchall()[0][0]))
        return pages

    execute("postgres", "CREATE EXTENSION neon_test_utils", "CREATE DATABASE source")

    # A table whose free space map and visibility map hold nothing: its pages are full (185
    # of these rows fill one), and an open transaction keeps them from being all-visible.
    holder = endpoint.connect(dbname="source")
    holder.cursor().execute("BEGIN; SELECT pg_current_xact_id()")
    execute(
        "source",
        "CREATE EXTENSION pageinspect",
        "CREATE TABLE t (a bigint, b bigint)",
        "INSERT INTO t SELECT g, g FROM generate_series(1, 185 * 40) g",
        "VACUUM t",
    )
    holder.close()

    # VACUUM initialized the pages it looked at in shared buffers only. Once they have left,
    # they are all zeros again, and that is what the first copy gets.
    execute("postgres", "SELECT clear_buffer_cache()")
    zero_pages = map_pages("source")
    assert len(zero_pages) == 4, "expected three FSM pages and one VM page"
    assert all(page == bytes(8192) for page in zero_pages)

    copy_database("source", "copy1")
    execute("postgres", "CHECKPOINT")  # writes copy1's map pages out

    # While copy1's pages are still in shared buffers: what they hold goes into copy2
    copy_database("copy1", "copy2")
    execute("postgres", "CHECKPOINT")

    # Now read copy1's pages back, from the local file cache if there is one
    execute("postgres", "SELECT clear_buffer_cache()")
    copy_database("copy1", "copy3")
    assert map_pages("copy1") == zero_pages

    # And copy2's from the page server, with nothing cached in the compute
    endpoint.stop()
    endpoint.start()
    copy_database("copy2", "copy4")
    assert map_pages("copy2") == zero_pages


#
# Test DROP DATABASE
#
def test_dropdb(neon_simple_env: NeonEnv, test_output_dir):
    env = neon_simple_env
    endpoint = env.endpoints.create_start("main")

    with endpoint.cursor() as cur:
        cur.execute("CREATE DATABASE foodb")

        lsn_before_drop = query_scalar(cur, "SELECT pg_current_wal_insert_lsn()")

        dboid = query_scalar(cur, "SELECT oid FROM pg_database WHERE datname='foodb';")

    with endpoint.cursor() as cur:
        cur.execute("DROP DATABASE foodb")

        cur.execute("CHECKPOINT")

        lsn_after_drop = query_scalar(cur, "SELECT pg_current_wal_insert_lsn()")

    # Create two branches before and after database drop.
    env.create_branch(
        "test_before_dropdb", ancestor_branch_name="main", ancestor_start_lsn=lsn_before_drop
    )
    endpoint_before = env.endpoints.create_start("test_before_dropdb")

    env.create_branch(
        "test_after_dropdb", ancestor_branch_name="main", ancestor_start_lsn=lsn_after_drop
    )
    endpoint_after = env.endpoints.create_start("test_after_dropdb")

    # Test that database exists on the branch before drop
    endpoint_before.connect(dbname="foodb").close()

    # Test that database subdir exists on the branch before drop
    assert endpoint_before.pgdata_dir
    dbpath = pathlib.Path(endpoint_before.pgdata_dir) / "base" / str(dboid)
    log.info(dbpath)

    assert os.path.isdir(dbpath) is True

    # Test that database subdir doesn't exist on the branch after drop
    assert endpoint_after.pgdata_dir
    dbpath = pathlib.Path(endpoint_after.pgdata_dir) / "base" / str(dboid)
    log.info(dbpath)

    assert os.path.isdir(dbpath) is False

    # Check that we restore the content of the datadir correctly
    check_restored_datadir_content(test_output_dir, env, endpoint)
