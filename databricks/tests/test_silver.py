"""Silver: schema enforcement, validation, unit standardisation, de-duplication."""

from __future__ import annotations

from datetime import date
from decimal import Decimal

import pytest

from conftest import DAY, record
from mandiflow import silver


def reasons(frame) -> list[str | None]:
    return [row["rejection_reason"] for row in silver.validate(silver.standardise(frame)).collect()]


# -- standardise ------------------------------------------------------------
def test_columns_get_their_types(bronze_rows):
    row = silver.standardise(bronze_rows([record()])).first()

    assert row["arrival_date"] == date(2026, 12, 4)
    assert row["commodity_code"] == 1
    assert row["modal_price"] == Decimal("2500.00")
    assert row["source_modal_price"] == "2500"


def test_names_are_trimmed_and_keep_their_casing(bronze_rows):
    row = silver.standardise(
        bronze_rows([record(market="  Khanna   Mandi ", commodity="Bhindi(Ladies Finger)", grade="FAQ")])
    ).first()

    assert row["market"] == "Khanna Mandi"
    assert row["commodity"] == "Bhindi(Ladies Finger)"
    assert row["grade"] == "FAQ"


@pytest.mark.parametrize(
    ("source", "official"),
    [
        ("Chattisgarh", "Chhattisgarh"),
        ("Uttrakhand", "Uttarakhand"),
        ("NCT of Delhi", "Delhi"),
        ("  pondicherry ", "Puducherry"),
        ("Punjab", "Punjab"),
    ],
)
def test_states_get_their_official_name(bronze_rows, source, official):
    assert silver.standardise(bronze_rows([record(state=source)])).first()["state"] == official


def test_blank_variety_and_grade_become_not_specified(bronze_rows):
    row = silver.standardise(bronze_rows([record(variety="", grade=None)])).first()

    assert (row["variety"], row["grade"]) == ("Not Specified", "Not Specified")


def test_thousands_separators_are_understood(bronze_rows):
    row = silver.standardise(bronze_rows([record(max_price="12,500", modal_price=" 2500.50 ")])).first()

    assert row["max_price"] == Decimal("12500.00")
    assert row["modal_price"] == Decimal("2500.50")


def test_unparseable_values_become_null_instead_of_failing(bronze_rows):
    row = silver.standardise(
        bronze_rows([record(arrival_date="2026-12-04", modal_price="NR", commodity_code="x")])
    ).first()

    assert row["arrival_date"] is None
    assert row["modal_price"] is None
    assert row["commodity_code"] is None
    assert row["source_arrival_date"] == "2026-12-04"


# -- validate ---------------------------------------------------------------
@pytest.mark.parametrize(
    ("overrides", "reason"),
    [
        ({}, None),
        ({"min_price": 2500, "max_price": 2500, "modal_price": 2500}, None),
        ({"market": "  "}, silver.MISSING_KEY_FIELD),
        ({"commodity": None}, silver.MISSING_KEY_FIELD),
        ({"arrival_date": "31/02/2026"}, silver.INVALID_DATE),
        ({"arrival_date": "03/12/2026"}, silver.DATE_MISMATCH),
        ({"modal_price": "NR"}, silver.INVALID_PRICE),
        ({"min_price": None}, silver.INVALID_PRICE),
        ({"min_price": 0}, silver.NON_POSITIVE_PRICE),
        ({"min_price": -5}, silver.NON_POSITIVE_PRICE),
        ({"min_price": 0.01, "max_price": 0.01, "modal_price": 0.01}, silver.PRICE_BELOW_FLOOR),
        ({"min_price": 1}, silver.PRICE_BELOW_FLOOR),
        ({"min_price": 10, "max_price": 12, "modal_price": 11}, None),
        ({"min_price": 2700, "modal_price": 2650}, silver.MIN_ABOVE_MAX),
        ({"modal_price": 2700}, silver.MODAL_OUTSIDE_RANGE),
        ({"modal_price": 2300}, silver.MODAL_OUTSIDE_RANGE),
    ],
)
def test_each_rule(bronze_rows, overrides, reason):
    assert reasons(bronze_rows([record(**overrides)])) == [reason]


def test_valid_and_rejected_rows_are_separated(bronze_rows):
    validated = silver.validate(
        silver.standardise(bronze_rows([record(), record(market="Doraha", modal_price=9999), record(market="Samrala")]))
    )

    assert {row["market"] for row in silver.valid_rows(validated).collect()} == {"Khanna", "Samrala"}
    rejected = silver.rejected_rows(validated).collect()
    assert [(row["market"], row["rejection_reason"]) for row in rejected] == [("Doraha", silver.MODAL_OUTSIDE_RANGE)]
    assert "rejection_reason" not in silver.valid_rows(validated).columns


# -- deduplicate ------------------------------------------------------------
def test_exact_duplicates_collapse_to_one_row(bronze_rows):
    refined, _ = silver.refine(bronze_rows([record(), record(), record()]))

    rows = refined.collect()
    assert len(rows) == 1
    assert rows[0]["source_row_count"] == 3


def test_most_recently_ingested_quote_wins(bronze_rows):
    refined, _ = silver.refine(bronze_rows([record(modal_price=2450), record(modal_price=2550)]))

    rows = refined.collect()
    assert [row["modal_price_per_quintal"] for row in rows] == [Decimal("2550.00")]
    assert rows[0]["source_row_count"] == 2


def test_different_variety_or_grade_is_a_different_quote(bronze_rows):
    refined, _ = silver.refine(bronze_rows([record(), record(variety="Lokwan"), record(grade="Non-FAQ")]))

    assert refined.count() == 3
    assert refined.select("price_key").distinct().count() == 3


def test_names_that_differ_only_in_spacing_are_the_same_quote(bronze_rows):
    refined, _ = silver.refine(bronze_rows([record(market="Khanna"), record(market=" Khanna ")]))

    assert refined.count() == 1


# -- to_silver --------------------------------------------------------------
def test_prices_are_given_per_quintal_and_per_kg(bronze_rows):
    refined, _ = silver.refine(bronze_rows([record(min_price=2405, max_price=2600, modal_price=2500)]))

    row = refined.first()
    assert row["min_price_per_quintal"] == Decimal("2405.00")
    assert row["min_price_per_kg"] == Decimal("24.0500")
    assert row["modal_price_per_kg"] == Decimal("25.0000")
    assert row["currency"] == "INR"


def test_price_key_depends_only_on_the_quote(bronze_rows):
    first, _ = silver.refine(bronze_rows([record(modal_price=2450)]))
    second, _ = silver.refine(bronze_rows([record(modal_price=2550)]))

    assert first.first()["price_key"] == second.first()["price_key"]
    assert first.first()["row_hash"] != second.first()["row_hash"]


def test_row_hash_is_stable_for_unchanged_prices(bronze_rows):
    first, _ = silver.refine(bronze_rows([record()]))
    second, _ = silver.refine(bronze_rows([record(), record()]))

    assert first.first()["row_hash"] == second.first()["row_hash"]


def test_rejected_rows_keep_what_the_source_sent(bronze_rows):
    _, rejected = silver.refine(bronze_rows([record(modal_price="NR")], ingest_date=DAY))

    row = rejected.first()
    assert row["rejection_reason"] == silver.INVALID_PRICE
    assert row["source_modal_price"] == "NR"
    assert row["modal_price"] is None
    assert row["ingest_date"] == DAY
