"""Silver: typed, validated, de-duplicated prices in standard units.

    bronze rows -> standardise -> validate -> valid rows -> combine repeats -> silver
                                         \\-> rejected rows -> quarantine

A row that fails a rule is not dropped: it goes to the quarantine table with
the reason, so data quality can be measured and a rule can be revisited.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from mandiflow.reference import PRICE_FLOOR_PER_QUINTAL, STATE_ALIASES

PRICE_TYPE = "decimal(12,2)"

# Agmarknet publishes every price in rupees per quintal (100 kg).
KG_PER_QUINTAL = 100

NOT_SPECIFIED = "Not Specified"

# The columns that identify one price quote.
NATURAL_KEY = ("arrival_date", "state", "district", "market", "commodity", "variety", "grade")

# Everything the source says about a quote. Two rows equal in all of these are the same row twice.
QUOTE_COLUMNS = (*NATURAL_KEY, "commodity_code", "min_price", "max_price", "modal_price")

MISSING_KEY_FIELD = "MISSING_KEY_FIELD"
INVALID_DATE = "INVALID_DATE"
DATE_MISMATCH = "DATE_MISMATCH"
INVALID_PRICE = "INVALID_PRICE"
NON_POSITIVE_PRICE = "NON_POSITIVE_PRICE"
PRICE_BELOW_FLOOR = "PRICE_BELOW_FLOOR"
MIN_ABOVE_MAX = "MIN_ABOVE_MAX"
MODAL_OUTSIDE_RANGE = "MODAL_OUTSIDE_RANGE"


def _clean_name(column: str) -> Column:
    """Trim and collapse repeated whitespace; an empty value becomes null.

    Casing is left alone: the source takes names from its own master lists
    ("FAQ", "Bhindi(Ladies Finger)"), and re-casing them would damage them.
    """
    collapsed = F.regexp_replace(F.trim(F.col(column)), r"\s+", " ")
    return F.when(collapsed != "", collapsed)


def _official_state(column: str) -> Column:
    """Replace the source's spelling of a state with its official name."""
    state = _clean_name(column)
    aliases = F.create_map(*[F.lit(text) for pair in STATE_ALIASES.items() for text in pair])
    return F.coalesce(aliases[F.lower(state)], state)


def _price(column: str) -> Column:
    """Text to decimal. Thousands separators appear in some records ("1,250")."""
    return F.expr(f"try_cast(regexp_replace(trim({column}), ',', '') as {PRICE_TYPE})")


def standardise(bronze: DataFrame) -> DataFrame:
    """Enforce the schema: every column gets its type and one spelling.

    Every cast is a ``try`` cast, so a bad value becomes null and is reported
    by ``validate`` instead of failing the job.
    """
    return bronze.select(
        F.to_date(F.try_to_timestamp(F.trim(F.col("arrival_date")), F.lit("dd/MM/yyyy"))).alias("arrival_date"),
        _official_state("state").alias("state"),
        _clean_name("district").alias("district"),
        _clean_name("market").alias("market"),
        _clean_name("commodity").alias("commodity"),
        F.expr("try_cast(trim(commodity_code) as int)").alias("commodity_code"),
        F.coalesce(_clean_name("variety"), F.lit(NOT_SPECIFIED)).alias("variety"),
        F.coalesce(_clean_name("grade"), F.lit(NOT_SPECIFIED)).alias("grade"),
        _price("min_price").alias("min_price"),
        _price("max_price").alias("max_price"),
        _price("modal_price").alias("modal_price"),
        # Originals, kept so a quarantined row shows what was actually sent.
        F.col("arrival_date").alias("source_arrival_date"),
        F.col("min_price").alias("source_min_price"),
        F.col("max_price").alias("source_max_price"),
        F.col("modal_price").alias("source_modal_price"),
        "ingest_date",
        "_source_file",
        "_ingested_at",
    )


def validate(standardised: DataFrame) -> DataFrame:
    """Add ``rejection_reason``: null for a valid row, else the first rule it breaks."""
    missing_key = F.col("state").isNull() | F.col("district").isNull() | F.col("market").isNull()
    missing_key = missing_key | F.col("commodity").isNull()
    invalid_price = F.col("min_price").isNull() | F.col("max_price").isNull() | F.col("modal_price").isNull()
    non_positive = (F.col("min_price") <= 0) | (F.col("max_price") <= 0) | (F.col("modal_price") <= 0)
    below_floor = F.least("min_price", "max_price", "modal_price") < PRICE_FLOOR_PER_QUINTAL
    modal_outside = (F.col("modal_price") < F.col("min_price")) | (F.col("modal_price") > F.col("max_price"))

    reason = (
        F.when(missing_key, MISSING_KEY_FIELD)
        .when(F.col("arrival_date").isNull(), INVALID_DATE)
        # The API is asked for one day; a record dated otherwise would land in
        # the wrong partition and survive a re-run of its own day.
        .when(F.col("arrival_date") != F.col("ingest_date"), DATE_MISMATCH)
        .when(invalid_price, INVALID_PRICE)
        .when(non_positive, NON_POSITIVE_PRICE)
        .when(below_floor, PRICE_BELOW_FLOOR)
        .when(F.col("min_price") > F.col("max_price"), MIN_ABOVE_MAX)
        .when(modal_outside, MODAL_OUTSIDE_RANGE)
    )
    return standardised.withColumn("rejection_reason", reason)


def valid_rows(validated: DataFrame) -> DataFrame:
    return validated.filter(F.col("rejection_reason").isNull()).drop("rejection_reason")


def rejected_rows(validated: DataFrame) -> DataFrame:
    return validated.filter(F.col("rejection_reason").isNotNull())


def price_key() -> Column:
    """Deterministic key of one price quote: the same quote always hashes to the same value."""
    parts = [F.col(c).cast("string") for c in NATURAL_KEY]
    return F.sha2(F.concat_ws("||", *parts), 256)


def row_hash() -> Column:
    """Hash of everything about a quote that can change between two loads.

    The upsert compares it to decide whether a row really changed, so that
    re-running a day whose data is the same rewrites nothing.
    """
    columns = ("commodity_code", "min_price", "max_price", "modal_price", "source_row_count", "source_price_count")
    parts = [F.coalesce(F.col(c).cast("string"), F.lit("")) for c in columns]
    return F.sha2(F.concat_ws("||", *parts), 256)


def distinct_rows(valid: DataFrame) -> DataFrame:
    """Drop rows that are the same row again, counting how often each occurred."""
    return valid.groupBy(*QUOTE_COLUMNS).agg(
        F.count(F.lit(1)).alias("_occurrences"),
        F.max("_ingested_at").alias("_ingested_at"),
        F.min("_source_file").alias("_source_file"),
    )


def deduplicate(valid: DataFrame) -> DataFrame:
    """One row per price quote.

    A row that occurs twice is counted once. Just under 2% of quotes also come
    as two or three rows with *different* prices (several lots of the same
    variety and grade in one market). Picking one would be arbitrary, so they are
    combined into the range they span: the lowest minimum, the highest
    maximum and the mean of the modal prices. ``source_price_count`` says how
    many different price rows a quote was built from.
    """
    return (
        distinct_rows(valid)
        .groupBy(*NATURAL_KEY)
        .agg(
            F.max("commodity_code").alias("commodity_code"),
            F.min("min_price").alias("min_price"),
            F.max("max_price").alias("max_price"),
            F.round(F.avg("modal_price"), 2).cast(PRICE_TYPE).alias("modal_price"),
            F.sum("_occurrences").cast("int").alias("source_row_count"),
            F.count(F.lit(1)).cast("int").alias("source_price_count"),
            F.max("_ingested_at").alias("_ingested_at"),
            F.min("_source_file").alias("_source_file"),
        )
    )


def to_silver(deduplicated: DataFrame) -> DataFrame:
    """Final silver shape: key, standard units, load metadata."""

    def per_kg(column: str) -> Column:
        return (F.col(column) / KG_PER_QUINTAL).cast("decimal(12,4)")

    return deduplicated.select(
        price_key().alias("price_key"),
        "arrival_date",
        "state",
        "district",
        "market",
        "commodity",
        "commodity_code",
        "variety",
        "grade",
        F.col("min_price").alias("min_price_per_quintal"),
        F.col("max_price").alias("max_price_per_quintal"),
        F.col("modal_price").alias("modal_price_per_quintal"),
        per_kg("min_price").alias("min_price_per_kg"),
        per_kg("max_price").alias("max_price_per_kg"),
        per_kg("modal_price").alias("modal_price_per_kg"),
        F.lit("INR").alias("currency"),
        "source_row_count",
        "source_price_count",
        row_hash().alias("row_hash"),
        "_source_file",
        "_ingested_at",
    )


def refine(bronze: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Bronze rows in, (silver rows, quarantine rows) out."""
    validated = validate(standardise(bronze))
    return to_silver(deduplicate(valid_rows(validated))), rejected_rows(validated)
