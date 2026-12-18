"""OmopDatabase as a library: from_env and run_trusted_query (used by the cohort engine)."""
import duckdb
import pytest

from omcp.db import OmopDatabase, connection_string_from_env


@pytest.fixture()
def db(tmp_path):
    path = tmp_path / "omop.duckdb"
    con = duckdb.connect(str(path))
    con.execute("CREATE SCHEMA cdm")
    con.execute("CREATE TABLE cdm.person AS SELECT i AS person_id, 1950 + (i % 50) AS year_of_birth FROM range(2500) t(i)")
    con.execute("CREATE TABLE cdm.observation_period AS SELECT i AS person_id FROM range(10) t(i)")
    con.close()
    env = {"DB_TYPE": "duckdb", "DB_PATH": str(path), "DB_READ_ONLY": "true", "CDM_SCHEMA": "cdm", "VOCAB_SCHEMA": "cdm"}
    return OmopDatabase.from_env(env)


def test_trusted_query_returns_all_rows_as_tuples(db):
    rows = db.run_trusted_query('SELECT person_id FROM "cdm"."person" ORDER BY person_id', "duckdb")
    assert len(rows) == 2500  # no row cap
    assert rows[0] == (0,)


def test_trusted_query_can_read_tables_the_model_tool_may_not(db):
    rows = db.run_trusted_query(
        'WITH a AS (SELECT person_id FROM "cdm"."observation_period") SELECT COUNT(*) FROM a', "duckdb"
    )
    assert rows == [(10,)]


def test_model_facing_read_query_stays_capped(db):
    csv = db.read_query("SELECT person_id FROM cdm.person")
    assert len(csv.strip().splitlines()) - 1 == db.row_limit


def test_connection_stays_read_only(db):
    with pytest.raises(Exception):
        db.run_trusted_query('DELETE FROM "cdm"."person"', "duckdb")
    assert db.run_trusted_query('SELECT COUNT(*) FROM "cdm"."person"', "duckdb") == [(2500,)]


@pytest.mark.parametrize(
    "env, expected",
    [
        ({"DB_TYPE": "mssql", "DB_HOST": "h", "DB_DATABASE": "d", "DB_USERNAME": "u", "DB_PASSWORD": "p@ss/word"},
         "mssql://u:p%40ss%2Fword@h:1433/d?driver=ODBC+Driver+18+for+SQL+Server&Encrypt=yes&TrustServerCertificate=no"),
        ({"DB_TYPE": "postgres", "DB_HOST": "h", "DB_PORT": "5432", "DB_DATABASE": "d", "DB_USERNAME": "u", "DB_PASSWORD": "p"},
         "postgresql://u:p@h:5432/d"),
    ],
)
def test_connection_string_from_env(env, expected):
    assert connection_string_from_env(env) == expected


def test_password_is_not_logged():
    redacted = OmopDatabase._redacted("mssql://u:secret@h:1433/d?driver=x")
    assert "secret" not in redacted
