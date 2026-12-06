"""Test fixtures: a local Spark session with Delta Lake, and builders for test data."""

from __future__ import annotations

import json
from collections.abc import Callable, Iterator
from datetime import date
from pathlib import Path

import pytest
from delta import configure_spark_with_delta_pip
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from mandiflow.bronze import RECORD_FIELDS
from mandiflow.config import Settings

# Locally the built-in catalog stands in for the Unity Catalog catalog.
CATALOG = "spark_catalog"
LAYER_SCHEMAS = ("bronze", "silver", "gold", "ops")

DAY = date(2026, 12, 4)


@pytest.fixture(scope="session")
def spark(tmp_path_factory: pytest.TempPathFactory) -> Iterator[SparkSession]:
    warehouse = tmp_path_factory.mktemp("warehouse")
    builder = (
        SparkSession.builder.master("local[2]")
        .appName("mandiflow-tests")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.warehouse.dir", str(warehouse))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.default.parallelism", "1")
        .config("spark.ui.enabled", "false")
        .config("spark.databricks.delta.snapshotPartitions", "1")
    )
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    yield session
    session.stop()


@pytest.fixture
def lakehouse(spark: SparkSession) -> Iterator[str]:
    """An empty lakehouse. Returns the catalog name."""
    for schema in LAYER_SCHEMAS:
        spark.sql(f"drop schema if exists {CATALOG}.{schema} cascade")
    yield CATALOG
    for schema in LAYER_SCHEMAS:
        spark.sql(f"drop schema if exists {CATALOG}.{schema} cascade")


def record(**overrides: object) -> dict[str, object]:
    """One API record. Field names are the API's; override any of them in lower case."""
    values: dict[str, object] = {
        "State": "Punjab",
        "District": "Ludhiana",
        "Market": "Khanna",
        "Commodity": "Wheat",
        "Commodity_Code": 1,
        "Variety": "Other",
        "Grade": "FAQ",
        "Arrival_Date": "04/12/2026",
        "Min_Price": 2400,
        "Max_Price": 2600,
        "Modal_Price": 2500,
    }
    by_lower_name = {name.lower(): name for name in RECORD_FIELDS}
    for key, value in overrides.items():
        values[by_lower_name[key]] = value
    return values


@pytest.fixture
def bronze_rows(spark: SparkSession) -> Callable[..., DataFrame]:
    """Build a bronze-shaped DataFrame from API records."""

    def build(records: list[dict[str, object]], ingest_date: date = DAY) -> DataFrame:
        rows = [
            (
                *[None if r[name] is None else str(r[name]) for name in RECORD_FIELDS],
                ingest_date,
                "landing/prices.json",
                index,
            )
            for index, r in enumerate(records)
        ]
        columns = ", ".join(f"{name.lower()} string" for name in RECORD_FIELDS)
        frame = spark.createDataFrame(rows, f"{columns}, ingest_date date, _source_file string, _order int")
        # Later records count as ingested later, which is what "newest wins" is tested against.
        ingested_at = "timestamp'2026-12-05 06:00:00' + make_interval(0, 0, 0, 0, 0, 0, _order)"
        return frame.withColumn("_ingested_at", F.expr(ingested_at)).drop("_order")

    return build


@pytest.fixture
def land(tmp_path: Path) -> Callable[..., Settings]:
    """Write API pages the way the ingestion pipeline lands them; returns the job settings.

    Every call is a new ingestion run, with its own folder, as in the lake.
    """
    root = tmp_path / "landing" / "mandi_prices"
    runs = iter(range(1, 1000))

    def write(
        records: list[dict[str, object]],
        day: date = DAY,
        *,
        page_size: int = 3,
        reported_total: int | None = None,
        **settings: float,
    ) -> Settings:
        landing_run = f"run-{next(runs):03d}"
        folder = root / f"arrival_date={day.isoformat()}" / f"run_id={landing_run}"
        folder.mkdir(parents=True)
        total = len(records) if reported_total is None else reported_total
        pages = [records[start : start + page_size] for start in range(0, len(records), page_size)] or [[]]
        for number, page in enumerate(pages):
            body = {
                "status": "ok",
                "message": "Resource lists",
                "total": total,
                "count": len(page),
                "limit": str(page_size),
                "offset": str(number * page_size),
                "records": page,
            }
            (folder / f"page_{number:05d}.json").write_text(json.dumps(body) + "\n", encoding="utf-8")
        return Settings(
            arrival_date=day,
            landing_root=str(root),
            landing_run=landing_run,
            catalog=CATALOG,
            run_id="test",
            **settings,
        )

    return write
