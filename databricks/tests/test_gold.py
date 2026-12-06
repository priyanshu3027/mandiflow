"""Gold: dimensions, surrogate keys and the price fact."""

from __future__ import annotations

from datetime import date
from decimal import Decimal

from conftest import record
from mandiflow import gold, silver


def silver_rows(bronze_rows, records):
    refined, _ = silver.refine(bronze_rows(records))
    return refined


def test_one_geography_per_district(bronze_rows):
    rows = silver_rows(
        bronze_rows,
        [
            record(district="Ludhiana", market="Khanna"),
            record(district="Ludhiana", market="Doraha"),
            record(district="Amritsar", market="Amritsar"),
            record(state="Haryana", district="Karnal", market="Karnal"),
        ],
    )

    geography = {row["district"]: row for row in gold.dim_geography(rows).collect()}

    assert set(geography) == {"Ludhiana", "Amritsar", "Karnal"}
    assert geography["Karnal"]["state"] == "Haryana"
    assert geography["Karnal"]["region"] == "North"
    assert geography["Karnal"]["country"] == "India"
    assert len({row["geography_key"] for row in geography.values()}) == 3


def test_unknown_state_gets_unknown_region(bronze_rows):
    rows = silver_rows(bronze_rows, [record(state="Atlantis")])

    assert gold.dim_geography(rows).first()["region"] == "Unknown"


def test_same_market_name_in_two_districts_is_two_markets(bronze_rows):
    rows = silver_rows(
        bronze_rows,
        [record(district="Ludhiana", market="Raikot"), record(district="Sangrur", market="Raikot")],
    )

    markets = gold.dim_market(rows).collect()

    assert len(markets) == 2
    assert len({row["market_key"] for row in markets}) == 2


def test_one_commodity_per_variety_and_grade(bronze_rows):
    rows = silver_rows(
        bronze_rows,
        [
            record(market="Khanna"),
            record(market="Doraha"),
            record(variety="Lokwan"),
            record(commodity="Potato", commodity_code=24, variety="Jyoti"),
        ],
    )

    commodities = {(row["commodity"], row["variety"]): row for row in gold.dim_commodity(rows).collect()}

    assert set(commodities) == {("Wheat", "Other"), ("Wheat", "Lokwan"), ("Potato", "Jyoti")}
    assert commodities[("Potato", "Jyoti")]["commodity_code"] == 24


def test_fact_keys_match_the_dimensions(bronze_rows):
    rows = silver_rows(bronze_rows, [record(), record(market="Doraha"), record(commodity="Potato", variety="Jyoti")])

    fact = gold.fact_daily_price(rows)

    assert fact.count() == 3
    assert fact.join(gold.dim_market(rows), "market_key", "left_anti").count() == 0
    assert fact.join(gold.dim_geography(rows), "geography_key", "left_anti").count() == 0
    assert fact.join(gold.dim_commodity(rows), "commodity_key", "left_anti").count() == 0


def test_fact_measures(bronze_rows):
    rows = silver_rows(bronze_rows, [record(min_price=2400, max_price=2650, modal_price=2500)])

    row = gold.fact_daily_price(rows).first()

    assert row["date_key"] == 20261204
    assert row["arrival_date"] == date(2026, 12, 4)
    assert row["modal_price_per_quintal"] == Decimal("2500.00")
    assert row["modal_price_per_kg"] == Decimal("25.0000")
    assert row["price_spread_per_quintal"] == Decimal("250.00")


def test_surrogate_keys_are_the_same_on_every_run(bronze_rows):
    first = gold.dim_market(silver_rows(bronze_rows, [record()])).first()["market_key"]
    later = silver_rows(bronze_rows, [record(modal_price=2450), record(commodity="Potato", variety="Jyoti")])
    second = gold.dim_market(later).first()["market_key"]

    assert first == second


def test_calendar(spark):
    calendar = {row["date"]: row for row in gold.dim_date(spark, date(2026, 1, 1), date(2026, 12, 31)).collect()}

    assert len(calendar) == 365
    friday = calendar[date(2026, 12, 4)]
    assert friday["date_key"] == 20261204
    assert (friday["year"], friday["quarter"], friday["month"], friday["day_of_month"]) == (2026, 4, 12, 4)
    assert (friday["month_name"], friday["year_month"]) == ("December", "2026-12")
    assert (friday["day_name"], friday["day_of_week"], friday["is_weekend"]) == ("Friday", 5, False)
    assert friday["fiscal_year"] == "FY2026-27"
    assert friday["crop_season"] == "Rabi"
    assert calendar[date(2026, 3, 31)]["fiscal_year"] == "FY2025-26"
    assert calendar[date(2026, 4, 1)]["fiscal_year"] == "FY2026-27"
    assert calendar[date(2026, 12, 6)]["is_weekend"] is True
    assert calendar[date(2026, 5, 15)]["crop_season"] == "Zaid"
    assert calendar[date(2026, 8, 15)]["crop_season"] == "Kharif"
