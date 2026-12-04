"""DEALLOCATE ALL and DISCARD ALL drop every prepared statement on the server
connection. PgCat must clear both that server connection's prepared-statement
cache and the calling client's tracked statement map when CommandComplete
reports either command, so subsequent prepared executions on the same server
connection re-prepare instead of failing with `prepared statement "PGCAT_N"
does not exist`."""

import os
import struct

import psycopg
import pytest

import utils
from utils import frontend

PORT = 6472
PG_PORT = int(os.environ.get("PGCAT_TEST_PG_PORT", "5432"))
DB = "deallocate_all_db"

CONFIG = f"""
[general]
host = "127.0.0.1"
port = {PORT}
admin_username = "admin_user"
admin_password = "admin_pass"

[pools.{DB}]
pool_mode = "transaction"
prepared_statements_cache_size = 100

[pools.{DB}.users.0]
username = "sharding_user"
password = "sharding_user"
pool_size = 1
statement_timeout = 0

[pools.{DB}.shards.0]
servers = [["127.0.0.1", {PG_PORT}, "primary"]]
database = "shard0"
"""


@pytest.fixture(scope="module")
def pgcat():
    process = utils.PgcatProcess(CONFIG, PORT).start()
    yield process
    process.stop()


def dsn():
    return f"host=127.0.0.1 port={PORT} dbname={DB} user=sharding_user password=sharding_user"


def raw_connect():
    sock, message = utils.raw_connection(PORT, DB)
    sock.settimeout(10)
    return sock, message


def simple_query(sql):
    return frontend(b"Q", sql.encode() + b"\0")


def parse(name, sql):
    return frontend(
        b"P", name.encode() + b"\0" + sql.encode() + b"\0" + struct.pack("!h", 0)
    )


def bind(statement):
    return frontend(b"B", b"\0" + statement.encode() + b"\0" + struct.pack("!hhh", 0, 0, 0))


def execute():
    return frontend(b"E", b"\0" + struct.pack("!i", 0))


SYNC = frontend(b"S", b"")


def answer(message):
    errors, rows = [], []
    while True:
        code, body = message()
        if code == b"E":
            errors.append(body)
        elif code == b"D":
            (length,) = struct.unpack("!i", body[2:6])
            rows.append(body[6 : 6 + length].decode())
        elif code == b"Z":
            return errors, rows


@pytest.mark.parametrize("reset_sql", ["DEALLOCATE ALL", "DISCARD ALL"])
def test_other_client_survives_reset_on_shared_backend(pgcat, reset_sql):
    with (
        psycopg.connect(dsn(), autocommit=True, prepare_threshold=0) as c1,
        psycopg.connect(dsn(), autocommit=True, prepare_threshold=0) as c2,
    ):
        assert c1.execute("SELECT 1").fetchone() == (1,)
        assert c2.execute("SELECT 1").fetchone() == (1,)

        # Runs on the pool's only backend connection and wipes its prepared statements.
        c1.execute(reset_sql)

        # c2 reuses the same backend; PgCat must re-prepare instead of failing.
        assert c2.execute("SELECT 1").fetchone() == (1,)
        # c1 can still prepare and execute new queries after clearing.
        assert c1.execute("SELECT 2").fetchone() == (2,)


def test_psycopg_rollback_does_not_poison_pool(pgcat):
    with (
        psycopg.connect(dsn(), autocommit=False, prepare_threshold=0) as c1,
        psycopg.connect(dsn(), autocommit=False, prepare_threshold=0) as c2,
    ):
        assert c1.execute("SELECT %s::int", (1,)).fetchone() == (1,)
        c1.commit()
        assert c2.execute("SELECT %s::int", (2,)).fetchone() == (2,)
        c2.commit()

        # In psycopg 3, rollback() clears its prepared cache and sends DEALLOCATE ALL.
        assert c1.execute("SELECT %s::int", (3,)).fetchone() == (3,)
        c1.rollback()

        assert c2.execute("SELECT %s::int", (4,)).fetchone() == (4,)
        c2.commit()
        assert c1.execute("SELECT %s::int", (5,)).fetchone() == (5,)
        c1.commit()


@pytest.mark.parametrize("reset_sql", ["DEALLOCATE ALL", "DISCARD ALL"])
def test_client_statement_map_cleared_after_reset(pgcat, reset_sql):
    sock, message = raw_connect()
    try:
        sock.sendall(parse("s1", "SELECT 'before'::text") + bind("s1") + execute() + SYNC)
        errors, rows = answer(message)
        assert errors == []
        assert rows == ["before"]

        sock.sendall(simple_query(reset_sql))
        errors, _ = answer(message)
        assert errors == []

        # Without re-parsing, binding s1 must fail just like on Postgres.
        sock.sendall(bind("s1") + execute() + SYNC)
        errors, _ = answer(message)
        assert errors, f"expected s1 to be gone after {reset_sql}"
        assert b'prepared statement "s1" does not exist' in errors[0]

        # Re-parsing s1 works cleanly.
        sock.sendall(parse("s1", "SELECT 'after'::text") + bind("s1") + execute() + SYNC)
        errors, rows = answer(message)
        assert errors == []
        assert rows == ["after"]
    finally:
        sock.close()


@pytest.mark.parametrize("reset_sql", ["DEALLOCATE ALL", "DISCARD ALL"])
def test_pipelined_reset_followed_by_parse(pgcat, reset_sql):
    """A Parse pipelined after DEALLOCATE ALL / DISCARD ALL in the same Sync batch
    must survive in both the client's statement map and the server's cache."""
    # Use a distinct SQL per parametrization so the Parse actually goes to Postgres
    # after the reset rather than hitting a pre-existing server-cache entry.
    after_sql = f"SELECT 'after_{reset_sql.split()[0].lower()}'::text"
    expected_val = f"after_{reset_sql.split()[0].lower()}"

    sock, message = raw_connect()
    try:
        sock.sendall(
            parse("s_reset", reset_sql)
            + parse("s_before", "SELECT 'before'::text")
            + SYNC
        )
        errors, _ = answer(message)
        assert errors == []

        # Pipeline: execute DEALLOCATE/DISCARD ALL, then Parse s_after before Sync.
        sock.sendall(
            bind("s_reset")
            + execute()
            + parse("s_after", after_sql)
            + SYNC
        )
        errors, _ = answer(message)
        assert errors == []

        # s_after was created after the reset, so binding it must succeed.
        sock.sendall(bind("s_after") + execute() + SYNC)
        errors, rows = answer(message)
        assert errors == []
        assert rows == [expected_val]

        # s_before was created before the reset, so it must be gone.
        sock.sendall(bind("s_before") + execute() + SYNC)
        errors, _ = answer(message)
        assert errors
        assert b'prepared statement "s_before" does not exist' in errors[0]
    finally:
        sock.close()

    # Another client preparing the same SQL on the shared backend must not hit
    # 42P05 ("prepared statement PGCAT_N already exists").
    with psycopg.connect(dsn(), autocommit=True, prepare_threshold=0) as c2:
        assert c2.execute(after_sql).fetchone() == (expected_val,)

