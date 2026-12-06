"""Gold: a star schema over the silver prices.

    fact_daily_price  --- dim_date
          |          \\--- dim_commodity   (commodity, variety, grade)
          |           \\-- dim_market      (one mandi)
          \\--------------- dim_geography   (district, state, region)

Surrogate keys are hashes of the natural key. The same member therefore gets
the same key on every run and on every day, which is what lets a day be
re-loaded, or dimensions and facts be loaded in any order, without a lookup
and without creating a second copy of anything.
"""

from __future__ import annotations

from datetime import date

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from mandiflow.reference import STATE_REGIONS, UNKNOWN_REGION

GEOGRAPHY_NATURAL_KEY = ("state", "district")
MARKET_NATURAL_KEY = ("state", "district", "market")
COMMODITY_NATURAL_KEY = ("commodity", "variety", "grade")


def surrogate_key(*columns: str) -> Column:
    """64-bit key from the natural key columns, which must not be null."""
    return F.xxhash64(F.concat_ws("||", *[F.col(c) for c in columns]))


def date_key(column: str) -> Column:
    """A date as the integer yyyymmdd."""
    return F.date_format(F.col(column), "yyyyMMdd").cast("int")


def _seen() -> list[Column]:
    return [
        F.min("arrival_date").alias("first_seen_date"),
        F.max("arrival_date").alias("last_seen_date"),
    ]


def dim_geography(silver: DataFrame) -> DataFrame:
    regions = F.create_map(*[F.lit(text) for pair in STATE_REGIONS.items() for text in pair])
    return (
        silver.groupBy(*GEOGRAPHY_NATURAL_KEY)
        .agg(*_seen())
        .select(
            surrogate_key(*GEOGRAPHY_NATURAL_KEY).alias("geography_key"),
            "district",
            "state",
            F.coalesce(regions[F.col("state")], F.lit(UNKNOWN_REGION)).alias("region"),
            F.lit("India").alias("country"),
            "first_seen_date",
            "last_seen_date",
        )
    )


def dim_market(silver: DataFrame) -> DataFrame:
    return (
        silver.groupBy(*MARKET_NATURAL_KEY)
        .agg(*_seen())
        .select(
            surrogate_key(*MARKET_NATURAL_KEY).alias("market_key"),
            "market",
            "district",
            "state",
            surrogate_key(*GEOGRAPHY_NATURAL_KEY).alias("geography_key"),
            "first_seen_date",
            "last_seen_date",
        )
    )


def dim_commodity(silver: DataFrame) -> DataFrame:
    return (
        silver.groupBy(*COMMODITY_NATURAL_KEY)
        .agg(F.max("commodity_code").alias("commodity_code"), *_seen())
        .select(
            surrogate_key(*COMMODITY_NATURAL_KEY).alias("commodity_key"),
            "commodity",
            "commodity_code",
            "variety",
            "grade",
            "first_seen_date",
            "last_seen_date",
        )
    )


def dim_date(spark: SparkSession, first: date, last: date) -> DataFrame:
    """One row per calendar day from ``first`` to ``last`` inclusive."""
    days = spark.sql(
        f"select explode(sequence(date'{first.isoformat()}', date'{last.isoformat()}', interval 1 day)) as date"
    )
    month = F.month("date")
    # India's financial year runs from April to March.
    fiscal_start = F.when(month >= 4, F.year("date")).otherwise(F.year("date") - 1)
    return days.select(
        date_key("date").alias("date_key"),
        "date",
        F.year("date").alias("year"),
        F.quarter("date").alias("quarter"),
        month.alias("month"),
        F.date_format("date", "MMMM").alias("month_name"),
        F.date_format("date", "yyyy-MM").alias("year_month"),
        F.dayofmonth("date").alias("day_of_month"),
        (F.weekday("date") + 1).alias("day_of_week"),  # 1 = Monday
        F.date_format("date", "EEEE").alias("day_name"),
        F.weekofyear("date").alias("week_of_year"),
        (F.weekday("date") >= 5).alias("is_weekend"),
        F.format_string("FY%d-%02d", fiscal_start, (fiscal_start + 1) % 100).alias("fiscal_year"),
        # Sowing seasons, which is how arrivals and prices are usually compared.
        F.when(month.between(6, 10), "Kharif").when(month.isin(4, 5), "Zaid").otherwise("Rabi").alias("crop_season"),
    )


def fact_daily_price(silver: DataFrame) -> DataFrame:
    """One row per price quote: a commodity (variety, grade) in a market on a day."""
    return silver.select(
        date_key("arrival_date").alias("date_key"),
        surrogate_key(*MARKET_NATURAL_KEY).alias("market_key"),
        surrogate_key(*GEOGRAPHY_NATURAL_KEY).alias("geography_key"),
        surrogate_key(*COMMODITY_NATURAL_KEY).alias("commodity_key"),
        "arrival_date",
        "min_price_per_quintal",
        "max_price_per_quintal",
        "modal_price_per_quintal",
        "modal_price_per_kg",
        (F.col("max_price_per_quintal") - F.col("min_price_per_quintal"))
        .cast("decimal(12,2)")
        .alias("price_spread_per_quintal"),
        "row_hash",
        "_ingested_at",
    )


def price_trend_view_sql(view: str, fact: str, geography: str, commodity: str) -> str:
    """Daily price of a commodity in a state, with its trend and volatility.

    This is a view, not a table, on purpose: a rolling window reaches into
    neighbouring days, so a stored copy would go stale whenever an earlier day
    is re-loaded. A view is always consistent with the fact.

    Volatility is the coefficient of variation (standard deviation divided by
    mean) of the daily state price over the last 30 calendar days. The state
    price is the plain mean of its markets' modal prices, because the source
    has no arrival quantities to weight by.
    """
    return f"""
create or replace view {view} as
with daily as (
    select
        f.arrival_date,
        g.state,
        g.region,
        c.commodity,
        count(*) as quotes,
        count(distinct f.market_key) as markets,
        cast(avg(f.modal_price_per_quintal) as decimal(12, 2)) as avg_modal_price_per_quintal,
        min(f.min_price_per_quintal) as lowest_price_per_quintal,
        max(f.max_price_per_quintal) as highest_price_per_quintal
    from {fact} as f
    inner join {geography} as g on f.geography_key = g.geography_key
    inner join {commodity} as c on f.commodity_key = c.commodity_key
    group by f.arrival_date, g.state, g.region, c.commodity
),

windowed as (
    select
        *,
        lag(avg_modal_price_per_quintal) over (
            partition by state, commodity order by arrival_date
        ) as previous_avg_modal_price_per_quintal,
        avg(avg_modal_price_per_quintal) over last_7_days as avg_modal_price_7d,
        avg(avg_modal_price_per_quintal) over last_30_days as avg_modal_price_30d,
        stddev_pop(avg_modal_price_per_quintal) over last_30_days as stddev_modal_price_30d,
        count(*) over last_30_days as days_reported_30d
    from daily
    window
        last_7_days as (
            partition by state, commodity
            order by datediff(arrival_date, date'2000-01-01')
            range between 6 preceding and current row
        ),
        last_30_days as (
            partition by state, commodity
            order by datediff(arrival_date, date'2000-01-01')
            range between 29 preceding and current row
        )
)

select
    arrival_date,
    state,
    region,
    commodity,
    quotes,
    markets,
    avg_modal_price_per_quintal,
    lowest_price_per_quintal,
    highest_price_per_quintal,
    cast(avg_modal_price_7d as decimal(12, 2)) as avg_modal_price_7d,
    cast(avg_modal_price_30d as decimal(12, 2)) as avg_modal_price_30d,
    cast(
        (avg_modal_price_per_quintal - previous_avg_modal_price_per_quintal) * 100
        / previous_avg_modal_price_per_quintal as decimal(12, 2)
    ) as change_from_previous_report_pct,
    cast(stddev_modal_price_30d * 100 / avg_modal_price_30d as decimal(12, 2)) as volatility_30d_pct,
    days_reported_30d
from windowed
"""
