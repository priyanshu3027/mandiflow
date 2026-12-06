"""Bronze: the API's records exactly as received, one row per record.

Data Factory lands each page of the API response as one file holding one
JSON document. A page looks like::

    {"status": "ok", "message": "Resource lists", "total": 21970, "count": 1000,
     "limit": "1000", "offset": "0",
     "records": [{"State": "Punjab", "Market": "Abohar", "Modal_Price": 2450, ...}, ...]}

Nothing is cleaned here. Every field is kept as a string so that a malformed
value can never fail the load (the API sends prices as numbers for recent
days and as text for old ones); typing and validation belong to silver.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

RECORD_FIELDS = (
    "State",
    "District",
    "Market",
    "Commodity",
    "Commodity_Code",
    "Variety",
    "Grade",
    "Arrival_Date",
    "Min_Price",
    "Max_Price",
    "Modal_Price",
)

# What the API puts in "message" when it has answered the query. Under load
# it sometimes answers HTTP 200 with "No query was recieved.", a total of 0
# and no records, which would otherwise pass for a day without prices.
RESULT_MESSAGE = "Resource lists"

# The explicit schema is what makes a renamed or missing field visible: it
# arrives as null instead of silently changing the table's columns.
PAGE_SCHEMA = T.StructType(
    [
        T.StructField("status", T.StringType()),
        T.StructField("message", T.StringType()),
        T.StructField("total", T.StringType()),
        T.StructField("count", T.StringType()),
        T.StructField("limit", T.StringType()),
        T.StructField("offset", T.StringType()),
        T.StructField(
            "records",
            T.ArrayType(T.StructType([T.StructField(name, T.StringType()) for name in RECORD_FIELDS])),
        ),
    ]
)


@dataclass(frozen=True)
class LandingCheck:
    """What was landed for a day, compared with what the API said exists."""

    pages: int
    unanswered_pages: int
    lowest_total: int
    expected_records: int
    landed_records: int

    @property
    def problem(self) -> str | None:
        if self.pages == 0:
            return "no pages were landed"
        if self.unanswered_pages:
            return f"{self.unanswered_pages} of {self.pages} pages are not API result pages"
        if self.lowest_total != self.expected_records:
            return f"pages disagree on the total: {self.lowest_total} and {self.expected_records}"
        if self.landed_records != self.expected_records:
            return f"the API reported {self.expected_records} records but {self.landed_records} were landed"
        return None


def read_pages(spark: SparkSession, landing_path: str) -> DataFrame:
    """Read the landed API pages for one day, remembering which file each came from."""
    return (
        spark.read.schema(PAGE_SCHEMA)
        .json(landing_path)
        .select("*", F.col("_metadata.file_path").alias("_source_file"))
    )


def check_landing(pages: DataFrame) -> LandingCheck:
    """Count pages and records.

    Every page repeats the total for the whole query, so what was landed can
    be compared with what exists without calling the API again. A difference
    means a page was lost or the data changed while it was being fetched. A
    page without a ``records`` array, or without the API's result message, is
    an error response that was saved as if it were data.
    """
    answered = F.col("records").isNotNull() & F.col("message").eqNullSafe(RESULT_MESSAGE)
    total = F.col("total").cast("long")
    row = pages.agg(
        F.count(F.lit(1)).alias("pages"),
        F.count(F.when(~answered, 1)).alias("unanswered_pages"),
        F.min(total).alias("lowest_total"),
        F.max(total).alias("expected_records"),
        F.sum(F.when(answered, F.size("records")).otherwise(0)).alias("landed_records"),
    ).first()
    return LandingCheck(
        pages=int(row["pages"]),
        unanswered_pages=int(row["unanswered_pages"]),
        lowest_total=int(row["lowest_total"] or 0),
        expected_records=int(row["expected_records"] or 0),
        landed_records=int(row["landed_records"] or 0),
    )


def to_bronze(pages: DataFrame, arrival_date: date) -> DataFrame:
    """One row per record, with snake_case column names and load metadata."""
    records = pages.select(F.explode("records").alias("record"), "_source_file")
    return records.select(
        *[F.col(f"record.{name}").alias(name.lower()) for name in RECORD_FIELDS],
        # The day that was requested from the API. Kept separately from the
        # record's own arrival_date text so silver can check they agree.
        F.lit(arrival_date).cast("date").alias("ingest_date"),
        "_source_file",
        F.current_timestamp().alias("_ingested_at"),
    )
