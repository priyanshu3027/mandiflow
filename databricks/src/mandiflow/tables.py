"""Delta tables: their definitions, and the three ways this project writes them.

* ``replace_day``      overwrite exactly one day's partition (bronze, quarantine)
* ``merge_day``        upsert one day and delete what the source no longer has (silver, fact)
* ``merge_dimension``  add new dimension members and widen the dates they were seen on

All three leave the table the same however many times they run for a day.

Tables are created from the explicit column lists below, never from a
DataFrame's schema. A write whose columns or types differ is rejected by
Delta instead of silently changing the table.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import date, datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from mandiflow.reference import PRICE_FLOOR_PER_QUINTAL


@dataclass(frozen=True)
class Table:
    schema: str
    name: str
    columns: str
    partitioned_by: str | None = None
    comment: str = ""
    # CHECK constraints, enforced by Delta on every write.
    constraints: dict[str, str] = field(default_factory=dict)

    def full_name(self, catalog: str) -> str:
        return f"{catalog}.{self.schema}.{self.name}"


BRONZE_PRICES = Table(
    schema="bronze",
    name="mandi_prices",
    partitioned_by="ingest_date",
    comment="Daily mandi price records exactly as returned by the data.gov.in API.",
    columns="""
        state string,
        district string,
        market string,
        commodity string,
        commodity_code string,
        variety string,
        grade string,
        arrival_date string,
        min_price string,
        max_price string,
        modal_price string,
        ingest_date date not null,
        _source_file string,
        _ingested_at timestamp
    """,
)

SILVER_PRICES = Table(
    schema="silver",
    name="mandi_prices",
    partitioned_by="arrival_date",
    comment="Validated, de-duplicated daily mandi prices. One row per price quote.",
    columns="""
        price_key string not null,
        arrival_date date not null,
        state string not null,
        district string not null,
        market string not null,
        commodity string not null,
        commodity_code int,
        variety string not null,
        grade string not null,
        min_price_per_quintal decimal(12,2) not null,
        max_price_per_quintal decimal(12,2) not null,
        modal_price_per_quintal decimal(12,2) not null,
        min_price_per_kg decimal(12,4) not null,
        max_price_per_kg decimal(12,4) not null,
        modal_price_per_kg decimal(12,4) not null,
        currency string not null,
        source_row_count int not null,
        source_price_count int not null,
        row_hash string not null,
        _source_file string,
        _ingested_at timestamp
    """,
    constraints={
        "prices_are_plausible": f"min_price_per_quintal >= {PRICE_FLOOR_PER_QUINTAL}",
        "prices_are_ordered": (
            "min_price_per_quintal <= modal_price_per_quintal and modal_price_per_quintal <= max_price_per_quintal"
        ),
    },
)

SILVER_QUARANTINE = Table(
    schema="silver",
    name="mandi_prices_quarantine",
    partitioned_by="ingest_date",
    comment="Rows that failed a silver validation rule, with the rule they failed.",
    columns="""
        arrival_date date,
        state string,
        district string,
        market string,
        commodity string,
        commodity_code int,
        variety string,
        grade string,
        min_price decimal(12,2),
        max_price decimal(12,2),
        modal_price decimal(12,2),
        source_arrival_date string,
        source_min_price string,
        source_max_price string,
        source_modal_price string,
        ingest_date date not null,
        _source_file string,
        _ingested_at timestamp,
        rejection_reason string not null
    """,
)

DIM_DATE = Table(
    schema="gold",
    name="dim_date",
    comment="Calendar. One row per day.",
    columns="""
        date_key int not null,
        date date not null,
        year int not null,
        quarter int not null,
        month int not null,
        month_name string not null,
        year_month string not null,
        day_of_month int not null,
        day_of_week int not null,
        day_name string not null,
        week_of_year int not null,
        is_weekend boolean not null,
        fiscal_year string not null,
        crop_season string not null
    """,
)

DIM_GEOGRAPHY = Table(
    schema="gold",
    name="dim_geography",
    comment="Districts with their state and region. One row per district.",
    columns="""
        geography_key bigint not null,
        district string not null,
        state string not null,
        region string not null,
        country string not null,
        first_seen_date date not null,
        last_seen_date date not null
    """,
)

DIM_MARKET = Table(
    schema="gold",
    name="dim_market",
    comment="Mandis (regulated wholesale markets). One row per market.",
    columns="""
        market_key bigint not null,
        market string not null,
        district string not null,
        state string not null,
        geography_key bigint not null,
        first_seen_date date not null,
        last_seen_date date not null
    """,
)

DIM_COMMODITY = Table(
    schema="gold",
    name="dim_commodity",
    comment="Commodities by variety and grade. One row per commodity, variety and grade.",
    columns="""
        commodity_key bigint not null,
        commodity string not null,
        commodity_code int,
        variety string not null,
        grade string not null,
        first_seen_date date not null,
        last_seen_date date not null
    """,
)

FACT_DAILY_PRICE = Table(
    schema="gold",
    name="fact_daily_price",
    partitioned_by="arrival_date",
    comment="Price of a commodity (variety, grade) in a market on a day, in rupees.",
    columns="""
        date_key int not null,
        market_key bigint not null,
        geography_key bigint not null,
        commodity_key bigint not null,
        arrival_date date not null,
        min_price_per_quintal decimal(12,2) not null,
        max_price_per_quintal decimal(12,2) not null,
        modal_price_per_quintal decimal(12,2) not null,
        modal_price_per_kg decimal(12,4) not null,
        price_spread_per_quintal decimal(12,2) not null,
        row_hash string not null,
        _ingested_at timestamp
    """,
)

LOAD_AUDIT = Table(
    schema="ops",
    name="load_audit",
    comment="One row per table written by a run: what went in and what changed.",
    columns="""
        run_id string not null,
        layer string not null,
        table_name string not null,
        arrival_date date not null,
        rows_in bigint not null,
        rows_inserted bigint not null,
        rows_updated bigint not null,
        rows_deleted bigint not null,
        rows_rejected bigint not null,
        logged_at timestamp not null
    """,
)

PRICE_TREND_VIEW = "state_commodity_price_trend"

BRONZE_TABLES = (BRONZE_PRICES, LOAD_AUDIT)
SILVER_TABLES = (SILVER_PRICES, SILVER_QUARANTINE, LOAD_AUDIT)
GOLD_TABLES = (DIM_DATE, DIM_GEOGRAPHY, DIM_MARKET, DIM_COMMODITY, FACT_DAILY_PRICE, LOAD_AUDIT)


@dataclass(frozen=True)
class Change:
    """What one write did to a table."""

    inserted: int = 0
    updated: int = 0
    deleted: int = 0

    @property
    def total(self) -> int:
        return self.inserted + self.updated + self.deleted


def ensure(spark: SparkSession, catalog: str, tables: tuple[Table, ...]) -> None:
    """Create the schemas, tables and constraints that do not exist yet."""
    for schema in sorted({table.schema for table in tables}):
        spark.sql(f"create schema if not exists {catalog}.{schema}")
    for table in tables:
        name = table.full_name(catalog)
        partition = f"partitioned by ({table.partitioned_by})" if table.partitioned_by else ""
        comment = f"comment '{table.comment}'" if table.comment else ""
        spark.sql(f"create table if not exists {name} ({table.columns}) using delta {partition} {comment}")
        if table.constraints:
            properties = {row["key"] for row in spark.sql(f"show tblproperties {name}").collect()}
            for constraint, condition in table.constraints.items():
                if f"delta.constraints.{constraint.lower()}" not in properties:
                    spark.sql(f"alter table {name} add constraint {constraint} check ({condition})")


def _in_table_order(spark: SparkSession, rows: DataFrame, name: str) -> DataFrame:
    """Select the table's columns, in its order. Fails if ``rows`` lacks one."""
    return rows.select(*spark.table(name).columns)


def replace_day(spark: SparkSession, rows: DataFrame, name: str, partition_column: str, day: date) -> None:
    """Overwrite one day's partition with ``rows``, and nothing else."""
    (
        _in_table_order(spark, rows, name)
        .write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"{partition_column} = '{day.isoformat()}'")
        .saveAsTable(name)
    )


def _run_merge(spark: SparkSession, rows: DataFrame, name: str, statement: str) -> Change:
    view = f"merge_source_{uuid.uuid4().hex}"
    _in_table_order(spark, rows, name).createOrReplaceTempView(view)
    try:
        result = spark.sql(statement.format(target=name, source=view)).first()
    finally:
        spark.catalog.dropTempView(view)
    return Change(
        inserted=int(result["num_inserted_rows"]),
        updated=int(result["num_updated_rows"]),
        deleted=int(result["num_deleted_rows"]),
    )


def merge_day(spark: SparkSession, rows: DataFrame, name: str, keys: tuple[str, ...], day: date) -> Change:
    """Make the table's rows for ``day`` equal to ``rows``.

    * a key that is new is inserted
    * a key whose ``row_hash`` differs is updated
    * a key the table has for this day but ``rows`` does not is deleted

    Unchanged rows are not touched, so loading the same data again changes
    nothing. The day is part of the match condition, so only that day's
    partition is read and rewritten.
    """
    this_day = f"date'{day.isoformat()}'"
    match = " and ".join(f"t.{key} = s.{key}" for key in keys)
    statement = f"""
        merge into {{target}} as t
        using (select * from {{source}} where arrival_date = {this_day}) as s
            on t.arrival_date = {this_day} and {match}
        when matched and t.row_hash <> s.row_hash then update set *
        when not matched then insert *
        when not matched by source and t.arrival_date = {this_day} then delete
    """
    return _run_merge(spark, rows, name, statement)


def merge_dimension(
    spark: SparkSession, rows: DataFrame, name: str, key: str, attributes: tuple[str, ...] = ()
) -> Change:
    """Add members that are new; for known members widen the dates they were seen on.

    ``attributes`` are descriptive columns that may be corrected by the source.
    They take the value from the most recent day, so re-loading an old day
    never overwrites a newer value.
    """
    changed = " or ".join(
        ["s.first_seen_date < t.first_seen_date", "s.last_seen_date > t.last_seen_date"]
        + [f"(s.last_seen_date >= t.last_seen_date and not (s.{column} <=> t.{column}))" for column in attributes]
    )
    assignments = ", ".join(
        [
            "t.first_seen_date = least(t.first_seen_date, s.first_seen_date)",
            "t.last_seen_date = greatest(t.last_seen_date, s.last_seen_date)",
        ]
        + [
            f"t.{column} = case when s.last_seen_date >= t.last_seen_date then s.{column} else t.{column} end"
            for column in attributes
        ]
    )
    statement = f"""
        merge into {{target}} as t
        using {{source}} as s
            on t.{key} = s.{key}
        when matched and ({changed}) then update set {assignments}
        when not matched then insert *
    """
    return _run_merge(spark, rows, name, statement)


def insert_missing(spark: SparkSession, rows: DataFrame, name: str, key: str) -> Change:
    """Insert the rows whose key the table does not have yet."""
    statement = f"""
        merge into {{target}} as t
        using {{source}} as s
            on t.{key} = s.{key}
        when not matched then insert *
    """
    return _run_merge(spark, rows, name, statement)


def log_load(
    spark: SparkSession,
    catalog: str,
    *,
    run_id: str,
    layer: str,
    table_name: str,
    day: date,
    rows_in: int,
    change: Change,
    rows_rejected: int = 0,
) -> None:
    """Append one row to the load audit."""
    entry = spark.createDataFrame(
        [
            (
                run_id,
                layer,
                table_name,
                day,
                rows_in,
                change.inserted,
                change.updated,
                change.deleted,
                rows_rejected,
                datetime.now(timezone.utc),
            )
        ],
        schema=(
            "run_id string, layer string, table_name string, arrival_date date, rows_in long, "
            "rows_inserted long, rows_updated long, rows_deleted long, rows_rejected long, logged_at timestamp"
        ),
    )
    entry.write.format("delta").mode("append").saveAsTable(LOAD_AUDIT.full_name(catalog))


def duplicate_keys(rows: DataFrame, key: str) -> int:
    """Number of key values that occur more than once."""
    return rows.groupBy(key).count().filter(F.col("count") > 1).count()
