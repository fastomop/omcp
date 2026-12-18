"""PostgreSQL -> SQL Server translation and the in-query row cap."""
import pytest

from omcp.transpiler import transpile_query


def tsql(sql: str, row_limit=None) -> str:
    return transpile_query(sql, "postgres", "tsql", row_limit=row_limit)


def test_limit_becomes_top():
    assert tsql("SELECT person_id FROM cdm.person LIMIT 5") == "SELECT TOP 5 person_id FROM cdm.person"


def test_date_minus_date_becomes_datediff():
    out = tsql("SELECT visit_end_date - visit_start_date AS los FROM cdm.visit_occurrence")
    assert "DATEDIFF(DAY, visit_start_date, visit_end_date)" in out


def test_integer_subtraction_is_left_alone():
    out = tsql("SELECT EXTRACT(YEAR FROM CURRENT_DATE) - year_of_birth AS age FROM cdm.person")
    assert "DATEDIFF" not in out


def test_epoch_days_pattern_becomes_datediff():
    out = tsql(
        "SELECT CAST(EXTRACT(epoch FROM CAST(b.visit_start_date AS TIMESTAMP) - "
        "CAST(a.visit_start_date AS TIMESTAMP)) / 86400 AS BIGINT) FROM a JOIN b ON a.person_id = b.person_id"
    )
    assert "DATEDIFF(DAY, a.visit_start_date, b.visit_start_date)" in out
    assert "EPOCH" not in out.upper()


@pytest.mark.parametrize(
    "interval, expected",
    [
        ("+ INTERVAL '30 days'", "DATEADD(DAY, 30, drug_exposure_start_date)"),
        ("- INTERVAL '1 year'", "DATEADD(YEAR, -(1), drug_exposure_start_date)"),
        ("+ '6 months'::interval", "DATEADD(MONTH, 6, drug_exposure_start_date)"),
        ("+ 7", "DATEADD(DAY, 7, drug_exposure_start_date)"),
    ],
)
def test_date_arithmetic_becomes_dateadd(interval, expected):
    out = tsql(f"SELECT drug_exposure_start_date {interval} AS d FROM cdm.drug_exposure")
    assert expected in out


def test_filter_becomes_case():
    out = tsql(
        "SELECT COUNT(*) FILTER (WHERE gender_concept_id = 8507) AS m, "
        "COUNT(DISTINCT person_id) FILTER (WHERE year_of_birth > 1990) AS y FROM cdm.person"
    )
    assert "FILTER" not in out
    assert "COUNT_BIG(CASE WHEN gender_concept_id = 8507 THEN 1 END)" in out
    assert "COUNT_BIG(DISTINCT CASE WHEN year_of_birth > 1990 THEN person_id END)" in out


def test_group_by_ordinal_is_expanded():
    out = tsql("SELECT gender_concept_id, COUNT(*) AS n FROM cdm.person GROUP BY 1")
    assert "GROUP BY gender_concept_id" in out


def test_ilike_becomes_lower_like():
    out = tsql("SELECT concept_id FROM vocab.concept WHERE concept_name ILIKE '%asthma%'")
    assert "LOWER(concept_name) LIKE LOWER('%asthma%')" in out


def test_row_cap_goes_inside_a_query_that_starts_with_a_cte():
    out = tsql("WITH a AS (SELECT person_id FROM cdm.person) SELECT person_id FROM a", row_limit=1000)
    assert out.startswith("WITH a AS")
    assert "SELECT TOP 1000 person_id FROM a" in out


def test_row_cap_keeps_a_smaller_limit_and_lowers_a_larger_one():
    assert "TOP 5 " in tsql("SELECT person_id FROM cdm.person LIMIT 5", row_limit=1000)
    assert "TOP 1000 " in tsql("SELECT person_id FROM cdm.person LIMIT 5000", row_limit=1000)


@pytest.mark.parametrize("target", ["postgres", "duckdb", "databricks"])
def test_row_cap_on_other_dialects(target):
    out = transpile_query("SELECT person_id FROM cdm.person", "postgres", target, row_limit=1000)
    assert out.endswith("LIMIT 1000")
