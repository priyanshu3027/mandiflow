"""Bronze: reading landed API pages."""

from __future__ import annotations

import json

from conftest import DAY, record
from mandiflow import bronze


def test_every_record_becomes_one_row_of_strings(spark, land):
    settings = land(
        [record(market="Khanna"), record(market="Doraha"), record(market="Sahnewal"), record(market="Jagraon")]
    )

    rows = bronze.to_bronze(bronze.read_pages(spark, settings.landing_path), DAY)

    assert rows.count() == 4
    assert {field.dataType.simpleString() for field in rows.schema.fields if not field.name.startswith("_")} == {
        "string",
        "date",
    }
    first = rows.filter("market = 'Khanna'").first()
    assert first["modal_price"] == "2500"
    assert first["arrival_date"] == "04/12/2026"
    assert first["ingest_date"] == DAY
    assert first["_source_file"].endswith("arrival_date=2026-12-04/run_id=run-001/page_00000.json")
    assert first["_ingested_at"] is not None


def test_numbers_and_text_are_both_accepted(spark, land):
    # The API sends prices as numbers for recent days and as text for old ones.
    settings = land(
        [record(modal_price=2500, commodity_code=1), record(market="Doraha", modal_price="2500", commodity_code="1")]
    )

    rows = bronze.to_bronze(bronze.read_pages(spark, settings.landing_path), DAY).collect()

    assert {(row["modal_price"], row["commodity_code"]) for row in rows} == {("2500", "1")}


def test_a_field_missing_from_the_source_arrives_as_null(spark, land):
    incomplete = record()
    del incomplete["Grade"]
    settings = land([incomplete])

    row = bronze.to_bronze(bronze.read_pages(spark, settings.landing_path), DAY).first()

    assert row["grade"] is None
    assert row["market"] == "Khanna"


def test_a_field_the_source_adds_is_ignored(spark, land):
    settings = land([{**record(), "Arrival_Tonnes": 12.5}])

    rows = bronze.to_bronze(bronze.read_pages(spark, settings.landing_path), DAY)

    assert "arrival_tonnes" not in rows.columns


def test_complete_landing_has_no_problem(spark, land):
    settings = land([record(market=f"Market {n}") for n in range(7)], page_size=3)

    check = bronze.check_landing(bronze.read_pages(spark, settings.landing_path))

    assert (check.pages, check.lowest_total, check.expected_records, check.landed_records) == (3, 7, 7, 7)
    assert check.problem is None


def test_missing_page_is_reported(spark, land):
    settings = land([record(market=f"Market {n}") for n in range(7)], reported_total=10)

    check = bronze.check_landing(bronze.read_pages(spark, settings.landing_path))

    assert check.problem == "the API reported 10 records but 7 were landed"


def test_error_response_saved_as_a_page_is_reported(spark, land):
    settings = land([record()])
    with open(f"{settings.landing_path}/page_00001.json", "w", encoding="utf-8") as landed:
        landed.write('{"error": "Rate limit exceeded"}\n')

    check = bronze.check_landing(bronze.read_pages(spark, settings.landing_path))

    assert check.problem == "1 of 2 pages are not API result pages"


def test_empty_answer_under_load_is_not_mistaken_for_an_empty_day(spark, land):
    # What the API really sends when it is overloaded: HTTP 200, total 0, no records.
    settings = land([])
    empty_answer = {"status": "ok", "message": "No query was recieved.", "total": 0, "count": 0, "records": []}
    with open(f"{settings.landing_path}/page_00000.json", "w", encoding="utf-8") as landed:
        landed.write(json.dumps(empty_answer) + "\n")

    check = bronze.check_landing(bronze.read_pages(spark, settings.landing_path))

    assert check.problem == "1 of 1 pages are not API result pages"


def test_pages_that_disagree_on_the_total_are_reported(spark, land):
    settings = land([record(market=f"Market {n}") for n in range(6)], page_size=3)
    with open(f"{settings.landing_path}/page_00001.json", encoding="utf-8") as landed:
        page = json.loads(landed.read())
    with open(f"{settings.landing_path}/page_00001.json", "w", encoding="utf-8") as landed:
        landed.write(json.dumps({**page, "total": 9}) + "\n")

    check = bronze.check_landing(bronze.read_pages(spark, settings.landing_path))

    assert check.problem == "pages disagree on the total: 6 and 9"


def test_file_with_a_byte_order_mark_is_read(spark, land):
    # Data Factory's JSON sink can write a UTF-8 byte order mark.
    settings = land([record()])
    path = f"{settings.landing_path}/page_00000.json"
    with open(path, encoding="utf-8") as landed:
        content = landed.read()
    with open(path, "w", encoding="utf-8-sig") as landed:
        landed.write(content)

    check = bronze.check_landing(bronze.read_pages(spark, settings.landing_path))

    assert (check.pages, check.landed_records, check.problem) == (1, 1, None)


def test_a_day_with_no_records_is_complete(spark, land):
    settings = land([])

    check = bronze.check_landing(bronze.read_pages(spark, settings.landing_path))

    assert (check.pages, check.landed_records, check.problem) == (1, 0, None)
