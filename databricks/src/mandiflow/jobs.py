"""Entry points of the three job tasks: bronze, silver, gold.

Each processes exactly one arrival date and can be run again for that date at
any time. Each stops the run, before publishing anything further downstream,
when its input fails a check.
"""

from __future__ import annotations

import logging
from calendar import monthrange
from datetime import date

from pyspark.errors import AnalysisException
from pyspark.sql import DataFrame, SparkSession

from mandiflow import bronze as bronze_layer
from mandiflow import gold as gold_layer
from mandiflow import silver as silver_layer
from mandiflow import tables
from mandiflow.config import Settings, parse_args

log = logging.getLogger("mandiflow")


class DataQualityError(RuntimeError):
    """The data for this day must not be published as it is."""


def _spark() -> SparkSession:
    return SparkSession.builder.getOrCreate()


def _setup_logging() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")


def _day(column: str, day: date) -> str:
    return f"{column} = date'{day.isoformat()}'"


# --------------------------------------------------------------------------
# Bronze
# --------------------------------------------------------------------------
def run_bronze(spark: SparkSession, settings: Settings) -> int:
    """Load one day's landed API pages into bronze. Returns the rows written."""
    tables.ensure(spark, settings.catalog, tables.BRONZE_TABLES)
    name = tables.BRONZE_PRICES.full_name(settings.catalog)

    try:
        pages = bronze_layer.read_pages(spark, settings.landing_path)
        check = bronze_layer.check_landing(pages)
    except AnalysisException as error:
        if "PATH_NOT_FOUND" in str(error) or "Path does not exist" in str(error):
            raise DataQualityError(f"Nothing has been landed at {settings.landing_path}") from error
        raise
    log.info("landing %s: %s", settings.landing_path, check)
    if check.problem:
        raise DataQualityError(f"Landing for {settings.arrival_date} is not usable: {check.problem}")

    rows = bronze_layer.to_bronze(pages, settings.arrival_date)
    tables.replace_day(spark, rows, name, "ingest_date", settings.arrival_date)

    written = spark.table(name).where(_day("ingest_date", settings.arrival_date)).count()
    tables.log_load(
        spark,
        settings.catalog,
        run_id=settings.run_id,
        layer="bronze",
        table_name=name,
        day=settings.arrival_date,
        rows_in=check.landed_records,
        change=tables.Change(inserted=written),
    )
    log.info("bronze %s: %d rows", settings.arrival_date, written)
    return written


# --------------------------------------------------------------------------
# Silver
# --------------------------------------------------------------------------
def run_silver(spark: SparkSession, settings: Settings) -> tables.Change:
    """Refine one day from bronze into silver; rejected rows go to quarantine."""
    tables.ensure(spark, settings.catalog, tables.SILVER_TABLES)
    silver_name = tables.SILVER_PRICES.full_name(settings.catalog)
    quarantine_name = tables.SILVER_QUARANTINE.full_name(settings.catalog)

    bronze_day = spark.table(tables.BRONZE_PRICES.full_name(settings.catalog)).where(
        _day("ingest_date", settings.arrival_date)
    )
    validated = silver_layer.validate(silver_layer.standardise(bronze_day))
    valid = silver_layer.valid_rows(validated)
    rejected = silver_layer.rejected_rows(validated)

    # Quarantine first: if the run is stopped below, the evidence is already saved.
    tables.replace_day(spark, rejected, quarantine_name, "ingest_date", settings.arrival_date)
    rows_in = bronze_day.count()
    reasons = {
        row["rejection_reason"]: row["count"]
        for row in spark.table(quarantine_name)
        .where(_day("ingest_date", settings.arrival_date))
        .groupBy("rejection_reason")
        .count()
        .collect()
    }
    rows_rejected = sum(reasons.values())
    log.info("silver %s: %d rows in, %d rejected %s", settings.arrival_date, rows_in, rows_rejected, reasons)
    if rows_in and rows_rejected / rows_in > settings.max_reject_ratio:
        raise DataQualityError(
            f"{rows_rejected} of {rows_in} rows for {settings.arrival_date} failed validation "
            f"(limit {settings.max_reject_ratio:.0%}): {reasons}. Silver was not changed."
        )

    # With correct paging the source never sends the same row twice. Exact
    # repeats mean the API pages overlapped, and then other rows are missing:
    # stop instead of publishing a day that looks complete and is not.
    rows_valid = rows_in - rows_rejected
    repeats = rows_valid - silver_layer.distinct_rows(valid).count()
    log.info("silver %s: %d valid rows, %d exact repeats", settings.arrival_date, rows_valid, repeats)
    if rows_valid and repeats / rows_valid > settings.max_duplicate_ratio:
        raise DataQualityError(
            f"{repeats} of {rows_valid} valid rows for {settings.arrival_date} repeat another row "
            f"(limit {settings.max_duplicate_ratio:.0%}). The API pages probably overlapped. Silver was not changed."
        )

    refined = silver_layer.to_silver(silver_layer.deduplicate(valid))
    change = tables.merge_day(spark, refined, silver_name, ("price_key",), settings.arrival_date)
    tables.log_load(
        spark,
        settings.catalog,
        run_id=settings.run_id,
        layer="silver",
        table_name=silver_name,
        day=settings.arrival_date,
        rows_in=rows_in,
        change=change,
        rows_rejected=rows_rejected,
    )
    log.info("silver %s: %s", settings.arrival_date, change)
    return change


# --------------------------------------------------------------------------
# Gold
# --------------------------------------------------------------------------
def _load_dimension(
    spark: SparkSession,
    settings: Settings,
    table: tables.Table,
    rows: DataFrame,
    key: str,
    attributes: tuple[str, ...],
) -> None:
    name = table.full_name(settings.catalog)
    if tables.duplicate_keys(rows, key):
        raise DataQualityError(f"Two members of {name} produce the same {key}")
    change = tables.merge_dimension(spark, rows, name, key, attributes)
    tables.log_load(
        spark,
        settings.catalog,
        run_id=settings.run_id,
        layer="gold",
        table_name=name,
        day=settings.arrival_date,
        rows_in=rows.count(),
        change=change,
    )
    log.info("gold %s: %s", name, change)


def run_gold(spark: SparkSession, settings: Settings) -> tables.Change:
    """Load the dimensions and the price fact for one day from silver."""
    tables.ensure(spark, settings.catalog, tables.GOLD_TABLES)
    catalog = settings.catalog
    day = settings.arrival_date
    silver_day = spark.table(tables.SILVER_PRICES.full_name(catalog)).where(_day("arrival_date", day))

    # Calendar: the whole year of the day being loaded.
    calendar = gold_layer.dim_date(spark, date(day.year, 1, 1), date(day.year, 12, monthrange(day.year, 12)[1]))
    tables.insert_missing(spark, calendar, tables.DIM_DATE.full_name(catalog), "date_key")

    dimensions = (
        (tables.DIM_GEOGRAPHY, gold_layer.dim_geography(silver_day), "geography_key", ("region",)),
        (tables.DIM_MARKET, gold_layer.dim_market(silver_day), "market_key", ()),
        (tables.DIM_COMMODITY, gold_layer.dim_commodity(silver_day), "commodity_key", ("commodity_code",)),
    )
    for table, members, key, attributes in dimensions:
        _load_dimension(spark, settings, table, members, key, attributes)

    fact_name = tables.FACT_DAILY_PRICE.full_name(catalog)
    change = tables.merge_day(
        spark, gold_layer.fact_daily_price(silver_day), fact_name, ("market_key", "commodity_key"), day
    )

    # Every key in the day's fact must exist in its dimension.
    fact_day = spark.table(fact_name).where(_day("arrival_date", day))
    for table, key in (
        (tables.DIM_DATE, "date_key"),
        (tables.DIM_GEOGRAPHY, "geography_key"),
        (tables.DIM_MARKET, "market_key"),
        (tables.DIM_COMMODITY, "commodity_key"),
    ):
        orphans = fact_day.join(spark.table(table.full_name(catalog)), key, "left_anti").count()
        if orphans:
            raise DataQualityError(f"{orphans} fact rows for {day} have a {key} that is not in {table.name}")
    silver_rows = silver_day.count()
    fact_rows = fact_day.count()
    if fact_rows != silver_rows:
        raise DataQualityError(f"Silver has {silver_rows} rows for {day} but the fact has {fact_rows}")

    spark.sql(
        gold_layer.price_trend_view_sql(
            view=f"{catalog}.gold.{tables.PRICE_TREND_VIEW}",
            fact=fact_name,
            geography=tables.DIM_GEOGRAPHY.full_name(catalog),
            commodity=tables.DIM_COMMODITY.full_name(catalog),
        )
    )
    tables.log_load(
        spark,
        catalog,
        run_id=settings.run_id,
        layer="gold",
        table_name=fact_name,
        day=day,
        rows_in=silver_rows,
        change=change,
    )
    log.info("gold %s: %s", fact_name, change)
    return change


# --------------------------------------------------------------------------
# Wheel entry points
# --------------------------------------------------------------------------
def bronze(argv: list[str] | None = None) -> None:
    _setup_logging()
    run_bronze(_spark(), parse_args(argv))


def silver(argv: list[str] | None = None) -> None:
    _setup_logging()
    run_silver(_spark(), parse_args(argv))


def gold(argv: list[str] | None = None) -> None:
    _setup_logging()
    run_gold(_spark(), parse_args(argv))


__all__ = ["DataQualityError", "bronze", "gold", "run_bronze", "run_gold", "run_silver", "silver"]
