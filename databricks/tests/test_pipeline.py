"""The three layers end to end on Delta tables: idempotency, re-runs, quality gates."""

from __future__ import annotations

from dataclasses import replace
from datetime import date
from decimal import Decimal

import pytest

from conftest import CATALOG, DAY, record
from mandiflow import jobs, tables

NEXT_DAY = date(2026, 12, 5)

RECORDS = [
    record(market="Khanna", modal_price=2500),
    record(market="Doraha", modal_price=2480),
    record(
        market="Khanna",
        commodity="Potato",
        commodity_code=24,
        variety="Jyoti",
        min_price=900,
        max_price=1200,
        modal_price=1000,
    ),
    record(district="Amritsar", market="Amritsar", modal_price=2520),
    record(state="Haryana", district="Karnal", market="Karnal", modal_price=2450),
]


def run_all(spark, settings):
    jobs.run_bronze(spark, settings)
    return jobs.run_silver(spark, settings), jobs.run_gold(spark, settings)


def contents(spark, table: tables.Table) -> list[tuple]:
    """Rows of a table without the load timestamp, in a stable order."""
    frame = spark.table(table.full_name(CATALOG))
    return sorted(tuple(row) for row in frame.drop("_ingested_at").collect())


def count(spark, table: tables.Table, where: str = "true") -> int:
    return spark.table(table.full_name(CATALOG)).where(where).count()


def modal_prices(spark) -> dict[tuple[str, str], Decimal]:
    rows = spark.sql(
        f"""
        select m.market, c.commodity, f.modal_price_per_quintal
        from {CATALOG}.gold.fact_daily_price f
        join {CATALOG}.gold.dim_market m using (market_key)
        join {CATALOG}.gold.dim_commodity c using (commodity_key)
        where f.arrival_date = date'{DAY.isoformat()}'
        """
    ).collect()
    return {(row["market"], row["commodity"]): row["modal_price_per_quintal"] for row in rows}


def test_first_load_builds_every_layer(spark, lakehouse, land):
    silver_change, fact_change = run_all(spark, land(RECORDS))

    assert count(spark, tables.BRONZE_PRICES) == 5
    assert count(spark, tables.SILVER_PRICES) == 5
    assert count(spark, tables.SILVER_QUARANTINE) == 0
    assert count(spark, tables.DIM_GEOGRAPHY) == 3
    assert count(spark, tables.DIM_MARKET) == 4
    assert count(spark, tables.DIM_COMMODITY) == 2
    assert count(spark, tables.DIM_DATE) == 365
    assert count(spark, tables.FACT_DAILY_PRICE) == 5
    assert silver_change == tables.Change(inserted=5)
    assert fact_change == tables.Change(inserted=5)


def test_running_a_day_again_changes_nothing(spark, lakehouse, land):
    settings = land(RECORDS)
    run_all(spark, settings)
    layers = (
        tables.SILVER_PRICES,
        tables.DIM_DATE,
        tables.DIM_GEOGRAPHY,
        tables.DIM_MARKET,
        tables.DIM_COMMODITY,
        tables.FACT_DAILY_PRICE,
    )
    before = {table.name: contents(spark, table) for table in layers}

    silver_change, fact_change = run_all(spark, settings)
    run_all(spark, settings)

    assert silver_change.total == 0
    assert fact_change.total == 0
    assert count(spark, tables.BRONZE_PRICES) == 5
    assert {table.name: contents(spark, table) for table in layers} == before


def test_rerun_is_recorded_as_a_merge_of_zero_rows(spark, lakehouse, land):
    settings = land(RECORDS)
    run_all(spark, settings)
    fact = tables.FACT_DAILY_PRICE.full_name(CATALOG)

    run_all(spark, settings)

    history = spark.sql(f"describe history {fact}").where("operation = 'MERGE'")
    metrics = history.orderBy("version", ascending=False).first()["operationMetrics"]
    assert metrics["numSourceRows"] == "5"
    assert metrics["numTargetRowsInserted"] == "0"
    assert metrics["numTargetRowsUpdated"] == "0"
    assert metrics["numTargetRowsDeleted"] == "0"


def test_rerun_applies_corrections_from_the_source(spark, lakehouse, land):
    run_all(spark, land(RECORDS))

    corrected = [
        record(market="Khanna", modal_price=2550),  # price corrected
        record(market="Doraha", modal_price=2480),  # unchanged
        # the Potato quote was withdrawn
        record(district="Amritsar", market="Amritsar", modal_price=2520),
        record(state="Haryana", district="Karnal", market="Karnal", modal_price=2450),
        record(market="Samrala", modal_price=2490),  # reported late
    ]
    silver_change, fact_change = run_all(spark, land(corrected))

    assert silver_change == tables.Change(inserted=1, updated=1, deleted=1)
    assert fact_change == tables.Change(inserted=1, updated=1, deleted=1)
    prices = modal_prices(spark)
    assert prices[("Khanna", "Wheat")] == Decimal("2550.00")
    assert prices[("Samrala", "Wheat")] == Decimal("2490.00")
    assert ("Khanna", "Potato") not in prices
    assert len(prices) == 5


def test_rerunning_one_day_leaves_other_days_alone(spark, lakehouse, land):
    run_all(spark, land(RECORDS))
    next_day = [{**r, "Arrival_Date": "05/12/2026"} for r in RECORDS[:3]]
    run_all(spark, land(next_day, NEXT_DAY))
    other_day = "arrival_date = date'2026-12-05'"
    before = sorted(tuple(r) for r in spark.table(f"{CATALOG}.gold.fact_daily_price").where(other_day).collect())

    run_all(spark, land(RECORDS[:1]))

    after = sorted(tuple(r) for r in spark.table(f"{CATALOG}.gold.fact_daily_price").where(other_day).collect())
    assert after == before
    assert count(spark, tables.FACT_DAILY_PRICE, "arrival_date = date'2026-12-04'") == 1
    assert count(spark, tables.SILVER_PRICES, "arrival_date = date'2026-12-05'") == 3
    assert count(spark, tables.BRONZE_PRICES, "ingest_date = date'2026-12-05'") == 3


def test_days_can_be_loaded_in_any_order(spark, lakehouse, land):
    next_day = [{**r, "Arrival_Date": "05/12/2026"} for r in RECORDS]
    run_all(spark, land(next_day, NEXT_DAY))
    run_all(spark, land(RECORDS))

    seen = {
        (row["first_seen_date"], row["last_seen_date"])
        for row in spark.table(tables.DIM_MARKET.full_name(CATALOG)).collect()
    }
    assert seen == {(DAY, NEXT_DAY)}
    assert count(spark, tables.DIM_MARKET) == 4
    assert count(spark, tables.FACT_DAILY_PRICE) == 10


def test_duplicate_quotes_are_loaded_once(spark, lakehouse, land):
    run_all(spark, land([*RECORDS, RECORDS[0], RECORDS[0]], max_duplicate_ratio=0.5))

    assert count(spark, tables.BRONZE_PRICES) == 7
    assert count(spark, tables.SILVER_PRICES) == 5
    assert count(spark, tables.FACT_DAILY_PRICE) == 5
    assert count(spark, tables.SILVER_PRICES, "source_row_count = 3 and source_price_count = 1") == 1


def test_invalid_rows_are_quarantined_and_not_published(spark, lakehouse, land):
    settings = land([*RECORDS, record(market="Jagraon", modal_price=9999)], max_reject_ratio=0.5)
    run_all(spark, settings)

    assert count(spark, tables.SILVER_PRICES) == 5
    assert count(spark, tables.FACT_DAILY_PRICE) == 5
    quarantined = spark.table(tables.SILVER_QUARANTINE.full_name(CATALOG)).collect()
    assert [(row["market"], row["rejection_reason"]) for row in quarantined] == [("Jagraon", "MODAL_OUTSIDE_RANGE")]

    run_all(spark, settings)
    assert count(spark, tables.SILVER_QUARANTINE) == 1


def test_too_many_invalid_rows_stop_the_run_before_silver_changes(spark, lakehouse, land):
    run_all(spark, land(RECORDS))
    before = contents(spark, tables.SILVER_PRICES)

    broken = [record(market=f"Market {n}", modal_price="NR") for n in range(4)] + RECORDS[:2]
    settings = land(broken)
    jobs.run_bronze(spark, settings)
    with pytest.raises(jobs.DataQualityError, match="4 of 6 rows"):
        jobs.run_silver(spark, settings)

    assert contents(spark, tables.SILVER_PRICES) == before
    assert count(spark, tables.SILVER_QUARANTINE, "rejection_reason = 'INVALID_PRICE'") == 4


def test_incomplete_landing_stops_the_run_before_bronze_changes(spark, lakehouse, land):
    run_all(spark, land(RECORDS))

    with pytest.raises(jobs.DataQualityError, match="reported 9 records but 2 were landed"):
        jobs.run_bronze(spark, land(RECORDS[:2], reported_total=9))

    assert count(spark, tables.BRONZE_PRICES) == 5


def test_a_day_that_was_never_landed_is_an_error(spark, lakehouse, land):
    settings = replace(land(RECORDS), arrival_date=date(2026, 1, 1))

    with pytest.raises(jobs.DataQualityError, match="Nothing has been landed"):
        jobs.run_bronze(spark, settings)


def test_a_new_ingestion_run_replaces_the_previous_one(spark, lakehouse, land):
    first = land(RECORDS)
    second = land(RECORDS[:2])
    assert first.landing_path != second.landing_path

    jobs.run_bronze(spark, first)
    jobs.run_bronze(spark, second)

    bronze = spark.table(tables.BRONZE_PRICES.full_name(CATALOG))
    assert bronze.count() == 2
    assert {row["_source_file"].split("/")[-2] for row in bronze.collect()} == {"run_id=run-002"}


def test_overlapping_pages_stop_the_run_before_silver_changes(spark, lakehouse, land):
    run_all(spark, land(RECORDS))
    before = contents(spark, tables.SILVER_PRICES)

    # What unsorted offset paging returns: the right number of records, but
    # some of them twice and others not at all.
    overlapping = [RECORDS[0], RECORDS[1], RECORDS[0], RECORDS[1], RECORDS[2]]
    settings = land(overlapping)
    jobs.run_bronze(spark, settings)
    with pytest.raises(jobs.DataQualityError, match=r"2 of 5 valid rows .* repeat another row"):
        jobs.run_silver(spark, settings)

    assert contents(spark, tables.SILVER_PRICES) == before


def test_a_day_without_prices_empties_that_day(spark, lakehouse, land):
    run_all(spark, land(RECORDS))

    run_all(spark, land([]))

    assert count(spark, tables.BRONZE_PRICES) == 0
    assert count(spark, tables.SILVER_PRICES) == 0
    assert count(spark, tables.FACT_DAILY_PRICE) == 0
    assert count(spark, tables.DIM_MARKET) == 4


def test_tables_reject_writes_that_break_the_schema(spark, lakehouse, land):
    run_all(spark, land(RECORDS))
    silver_name = tables.SILVER_PRICES.full_name(CATALOG)
    good = spark.table(silver_name).limit(1)

    with pytest.raises(Exception, match=r"(?i)schema|cannot|mismatch|type"):
        good.withColumn("modal_price_per_quintal", good["state"]).write.format("delta").mode("append").saveAsTable(
            silver_name
        )
    with pytest.raises(Exception, match=r"(?i)schema|unexpected|mismatch"):
        good.withColumn("arrival_tonnes", good["modal_price_per_kg"]).write.format("delta").mode("append").saveAsTable(
            silver_name
        )
    with pytest.raises(Exception, match=r"(?i)prices_are_ordered|constraint"):
        spark.sql(f"update {silver_name} set min_price_per_quintal = max_price_per_quintal + 1")
    with pytest.raises(Exception, match=r"(?i)prices_are_plausible|constraint"):
        spark.sql(f"update {silver_name} set min_price_per_quintal = 0.01")
    with pytest.raises(Exception, match=r"(?i)null"):
        spark.sql(f"update {silver_name} set market = null")
    assert count(spark, tables.SILVER_PRICES) == 5


def test_every_load_is_audited(spark, lakehouse, land):
    settings = land(RECORDS)
    run_all(spark, settings)
    run_all(spark, settings)

    audit = spark.table(tables.LOAD_AUDIT.full_name(CATALOG)).where("table_name like '%fact_daily_price'")
    changes = sorted(
        (row["rows_in"], row["rows_inserted"] + row["rows_updated"] + row["rows_deleted"]) for row in audit.collect()
    )
    assert changes == [(5, 0), (5, 5)]


def test_price_trend_view(spark, lakehouse, land):
    for day, price in ((date(2026, 12, 1), 2000), (date(2026, 12, 2), 2200), (date(2026, 12, 4), 2400)):
        arrival = day.strftime("%d/%m/%Y")
        run_all(
            spark,
            land(
                [
                    record(
                        market="Khanna",
                        arrival_date=arrival,
                        min_price=price - 100,
                        max_price=price + 100,
                        modal_price=price - 50,
                    ),
                    record(
                        market="Doraha",
                        arrival_date=arrival,
                        min_price=price - 100,
                        max_price=price + 100,
                        modal_price=price + 50,
                    ),
                ],
                day,
            ),
        )

    trend = {
        row["arrival_date"]: row
        for row in spark.table(f"{CATALOG}.gold.{tables.PRICE_TREND_VIEW}")
        .where("state = 'Punjab' and commodity = 'Wheat'")
        .collect()
    }

    assert len(trend) == 3
    latest = trend[date(2026, 12, 4)]
    assert (latest["quotes"], latest["markets"]) == (2, 2)
    assert latest["avg_modal_price_per_quintal"] == Decimal("2400.00")
    assert latest["lowest_price_per_quintal"] == Decimal("2300.00")
    assert latest["highest_price_per_quintal"] == Decimal("2500.00")
    assert latest["avg_modal_price_7d"] == Decimal("2200.00")
    assert latest["change_from_previous_report_pct"] == Decimal("9.09")
    # population standard deviation of 2000, 2200, 2400 is 163.30; mean 2200
    assert latest["volatility_30d_pct"] == Decimal("7.42")
    assert latest["days_reported_30d"] == 3
    assert trend[date(2026, 12, 1)]["change_from_previous_report_pct"] is None
