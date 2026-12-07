# MandiFlow: agri-commodity price lakehouse

An incremental batch pipeline for the daily wholesale prices of agricultural commodities in India's regulated markets (*mandis*).

Azure Data Factory pulls each day's prices from the [data.gov.in](https://www.data.gov.in/) Agmarknet API into ADLS Gen2. Databricks refines them through bronze, silver and gold Delta Lake layers into a star schema, which a Power BI report reads for price trends and volatility by commodity and state.

Any day can be loaded again, any number of times, in any order, and the tables end up the same.

## Architecture

```mermaid
flowchart LR
    api["data.gov.in API<br/>Agmarknet daily prices"]

    subgraph adf["Azure Data Factory"]
        direction TB
        key["Get API key<br/>(Key Vault, managed identity)"]
        count["Count records"]
        pages["For each page:<br/>copy to landing"]
        job["Run Databricks job"]
        key --> count --> pages --> job
    end

    subgraph lake["ADLS Gen2"]
        landing[("landing<br/>JSON pages, immutable")]
        delta[("lakehouse<br/>Delta tables")]
    end

    subgraph dbx["Databricks job, one arrival date"]
        direction TB
        bronze["bronze<br/>as received"]
        silver["silver<br/>typed, validated,<br/>de-duplicated"]
        gold["gold<br/>star schema"]
        bronze --> silver --> gold
    end

    pbi["Power BI<br/>trends and volatility"]

    api --> pages
    pages --> landing
    landing --> bronze
    job -.starts.-> bronze
    gold --- delta
    gold --> pbi
```

| Layer | Technology | What it holds |
| --- | --- | --- |
| Ingestion and orchestration | Azure Data Factory | Two pipelines and a daily trigger, kept as JSON in [`adf/`](adf) |
| Landing | ADLS Gen2 | The API's response pages, one file per page, never modified |
| Bronze | Delta Lake on Databricks | One row per API record, every field a string |
| Silver | Delta Lake on Databricks | Typed, validated, de-duplicated prices; rejected rows in a quarantine table |
| Gold | Delta Lake on Databricks | Star schema: one fact, four dimensions, one trend view |
| Serving | Power BI | Price trends and volatility by commodity and state |
| Infrastructure | Bicep | Everything above, with managed identities and no stored credentials: [`infra/main.bicep`](infra/main.bicep) |

## The source

[Variety-wise Daily Market Prices Data of Commodity](https://www.data.gov.in/resource/variety-wise-daily-market-prices-data-commodity), published by the Directorate of Marketing and Inspection, Ministry of Agriculture and Farmers Welfare. Each record is one price quote: a commodity, variety and grade in one market on one day, with its minimum, maximum and modal price in rupees per quintal.

A weekday has about 22,000 quotes from all over India, a Sunday far fewer. The resource goes back to 2006 and holds over 83 million records.

## Ingestion with Data Factory

[`pl_mandi_prices_daily`](adf/pipeline/pl_mandi_prices_daily.json) loads one arrival date:

1. **Get API key**: reads the key from Key Vault with the factory's managed identity. The output is hidden from run history.
2. **Count records**: asks the API how many records the day has.
3. **For each page**: copies one page per activity (5,000 records by default, two pages at a time) to `landing/mandi_prices/arrival_date=<date>/run_id=<pipeline run>/page_<n>.json`, exactly as the API sent it.
4. **Refine**: starts the Databricks job for the same date and the same run folder, and waits for it.

[`pl_mandi_prices_backfill`](adf/pipeline/pl_mandi_prices_backfill.json) calls the daily pipeline once per day of a date range. The daily trigger uses it to load the two most recent days every morning: yesterday, and the day before once more in case quotes were added or corrected after its first load.

Four things about this API shaped the pipeline. Each was found by running against it, not by reading its documentation.

**Offset paging without a sort loses records.** The API returns records in no fixed order, so consecutive pages overlap. For 4 December 2026 the API reports 21,970 records. Paging through them without a sort returned 21,970 records, but only 19,610 different ones: 2,360 came twice and 2,360 never came, and the count looked right. With a sort on the six fields that identify a quote (state, district, market, commodity, variety, grade) the same paging returned 21,970 different records, at 1,000 and at 5,000 records a page.

Those six fields still leave ties: 327 of that day's quotes come as two rows that differ only in price, and the sort leaves the order of such a pair open, so a pair lying across a page boundary could still lose a row. The dataset definition therefore sorts on the three prices as well. After that only identical rows can tie, and those can change places without anything being lost. Loading 4 December again with the longer sort changed no row.

**The API answers HTTP 200 with nothing when it is overloaded.** The body then says `"message": "No query was recieved."`, a total of 0 and no records. Taken at face value that is a day without prices, and loading it would empty the day. Bronze refuses any page that does not carry the API's normal result message, and any set of pages that disagree on the total.

**Requests time out and get rate-limited.** Gateway timeouts (504) and rate limits (429) are common. A single paginated copy fails as a whole on the first one, so every page is its own copy activity with its own retries.

**The key goes in the URL.** The API does not accept it as a header. The copy activity therefore hides both its input and its output from run history; with both hidden, Data Factory also leaves the query string out of error messages.

Landing files are never changed. Loading a day again writes a new run folder, and the job is told which run to read, so what was received on each attempt stays available.

## Lakehouse layers

The Databricks job has three tasks, one per layer, each for a single arrival date. The code is a Python package, [`databricks/src/mandiflow`](databricks/src/mandiflow), deployed as a wheel with a Databricks Asset Bundle and run on serverless compute. Runs for different dates queue behind each other, because they write to the same dimension tables.

### Bronze

`bronze.mandi_prices`, partitioned by `ingest_date`. One row per API record, with every field kept as a string (the API sends prices as numbers for recent days and as text for old ones), plus the source file and load time. The pages are read with an explicit schema, so a field the API renames arrives as null instead of changing the table.

Before anything is written, the landing is checked: every page is a real result page, all pages report the same total, and the number of records landed equals that total.

### Silver

`silver.mandi_prices`, partitioned by `arrival_date`. One row per price quote.

- **Schema enforcement.** Dates and prices are cast with `try` casts, so a bad value becomes a rejected row, not a failed job. The table is created from an explicit column list with `NOT NULL` columns and `CHECK` constraints, and Delta rejects any write that does not match.
- **Validation.** Each row is checked against the rules below. A row that fails goes to `silver.mandi_prices_quarantine` with the rule it failed and the values as the source sent them.
- **Standardisation.** Names are trimmed, states get their official names (`Chattisgarh` to `Chhattisgarh`, `NCT of Delhi` to `Delhi`), and prices are given per quintal, as published, and per kilogram.
- **De-duplication.** One row per quote. A row that arrives twice is counted once. Just under 2% of quotes arrive as two or three rows with different prices (several lots of the same variety and grade in one market); choosing one would be arbitrary, so they are combined into the range they span: the lowest minimum, the highest maximum and the mean of the modal prices. `source_price_count` records how many price rows a quote was built from.
- **MERGE upsert.** See [Idempotency](#idempotency).

| Rule | A row is rejected when |
| --- | --- |
| `MISSING_KEY_FIELD` | state, district, market or commodity is empty |
| `INVALID_DATE` | the arrival date is not a `dd/MM/yyyy` date |
| `DATE_MISMATCH` | the arrival date is not the day that was requested |
| `INVALID_PRICE` | a price is not a number |
| `NON_POSITIVE_PRICE` | a price is zero or negative |
| `PRICE_BELOW_FLOOR` | a price is under ₹10 a quintal (some markets enter 0.01 or 1 as a placeholder) |
| `MIN_ABOVE_MAX` | the minimum price is above the maximum |
| `MODAL_OUTSIDE_RANGE` | the modal price is outside the minimum and maximum |

Two limits stop a run before silver is changed: more than 20% of the day's rows rejected, or more than 2% being exact repeats of another row (the signature of overlapping pages; the source has a few repeats of its own, at most 0.6% of a day in the sixty days loaded so far).

### Gold

A star schema in the `gold` schema.

```mermaid
erDiagram
    fact_daily_price }o--|| dim_date : date_key
    fact_daily_price }o--|| dim_commodity : commodity_key
    fact_daily_price }o--|| dim_market : market_key
    fact_daily_price }o--|| dim_geography : geography_key

    fact_daily_price {
        int date_key FK
        bigint market_key FK
        bigint geography_key FK
        bigint commodity_key FK
        date arrival_date "partition"
        decimal min_price_per_quintal
        decimal max_price_per_quintal
        decimal modal_price_per_quintal
        decimal modal_price_per_kg
        decimal price_spread_per_quintal
    }
    dim_date {
        int date_key PK
        date date
        string fiscal_year
        string crop_season
    }
    dim_commodity {
        bigint commodity_key PK
        string commodity
        int commodity_code
        string variety
        string grade
    }
    dim_market {
        bigint market_key PK
        string market
        string district
        string state
    }
    dim_geography {
        bigint geography_key PK
        string district
        string state
        string region
    }
```

The grain of the fact is one price quote: a commodity (variety, grade) in a market on a day.

Surrogate keys are hashes of the natural key. A member gets the same key on every run and every day, so a day can be re-loaded, and facts and dimensions loaded in any order, without a key lookup.

`gold.state_commodity_price_trend` is a view over the star schema: the daily price of a commodity in a state with its 7-day average, change since the previous report, and 30-day volatility (standard deviation over mean). It is a view because a rolling window reaches into neighbouring days, and a stored copy would go stale whenever an earlier day is re-loaded.

## Idempotency

Each table is written in one of three ways, and each leaves the table the same however many times it runs for a day.

| Write | Tables | How |
| --- | --- | --- |
| Replace one day | bronze, quarantine | `replaceWhere` on the day's partition |
| Merge one day | silver, fact | `MERGE`: insert new keys, update keys whose `row_hash` changed, delete keys the source no longer has. The day is part of the match condition, so only its partition is read and rewritten |
| Merge dimension | dimensions | `MERGE`: insert new members, widen the dates a member was seen on |

Running a day twice merges zero rows the second time. Running it after the source corrected a price, withdrew a quote and added a late one gives one update, one delete and one insert. Other days are untouched. The tests in [`test_pipeline.py`](databricks/tests/test_pipeline.py) assert each of these.

Every write is recorded in `ops.load_audit` with the rows that went in and the rows inserted, updated and deleted.

## A day through the pipeline

The first cloud run loaded 4 December 2026 for all of India; the same day was then run again. These are the rows of `ops.load_audit` for the two runs.

| Table | Rows in | First run | Second run |
| --- | ---: | --- | --- |
| `bronze.mandi_prices` | 21,970 | day written | day replaced with the same 21,970 rows |
| `silver.mandi_prices` | 21,970 | 21,601 inserted, 42 quarantined | 0 inserted, 0 updated, 0 deleted |
| `gold.dim_geography` | 568 | 568 inserted | 0 inserted |
| `gold.dim_market` | 2,417 | 2,417 inserted | 0 inserted |
| `gold.dim_commodity` | 2,159 | 2,159 inserted | 0 inserted |
| `gold.fact_daily_price` | 21,601 | 21,601 inserted | 0 inserted, 0 updated, 0 deleted |

Of the 21,970 records, 42 were quarantined (all `PRICE_BELOW_FLOOR`), and 327 quotes came as two rows with different prices and were combined, which leaves 21,601 quotes. The Data Factory run took four and a half minutes: about one for the five API pages and three for the Databricks job.

## Sixty days

`pl_mandi_prices_backfill` then loaded 7 October to 5 December 2026, two days at a time, in 1 hour 55 minutes. All 60 daily runs succeeded.

| | Rows |
| --- | ---: |
| Records landed and written to bronze | 1,206,945 |
| Quarantined | −1,835 |
| Exact repeats of another row | −691 |
| Rows folded into a quote that came with two or three prices | −21,046 |
| Quotes in `silver.mandi_prices` and in `gold.fact_daily_price` | 1,183,373 |

- **Quarantine**: 1,806 `PRICE_BELOW_FLOOR`, 20 `MODAL_OUTSIDE_RANGE`, 6 `MIN_ABOVE_MAX` and 3 `NON_POSITIVE_PRICE`. That is 0.15% of what was received, and 0.35% on the worst day.
- **Combined quotes**: 20,747 quotes (1.75%) were built from more than one price row.
- **Dimensions**: 3,890 commodity, variety and grade combinations of 315 commodities; 3,416 markets; 621 districts in 30 states and union territories. Every fact row finds its row in all four dimensions.
- **Day sizes**: from 7,735 quotes on Sunday 15 November to 24,600 on Monday 12 October. A Sunday averages 12,100 quotes, a Thursday 22,400.
- **Re-run**: 4 December was in the range, so it was loaded a third time, after 58 other days had been merged into the same tables. Again nothing was inserted, updated or deleted.

## Late arrivals

A day after the backfill, the API held 1,742 more records for the sixty days already loaded: 1,737 for 5 December, which had been the newest day when it was loaded, 4 for 4 December and 1 for 28 November. That is the reason the daily trigger loads the day before yesterday again.

28 November to 6 December was then run again, before the trigger was switched on:

| Day | Records at first load | Records now | Quotes inserted | Quotes updated | Quotes deleted |
| --- | ---: | ---: | ---: | ---: | ---: |
| 28 November | 19,198 | 19,199 | 1 | 0 | 0 |
| 29 November to 3 December | 103,240 | 103,240 | 0 | 0 | 0 |
| 4 December | 21,970 | 21,974 | 4 | 0 | 0 |
| 5 December | 17,336 | 19,073 | 1,557 | 177 | 0 |
| 6 December | new | 9,001 | 8,977 | | |

The 177 updates are quotes that gained another price row, so their combined prices changed. Bronze now holds 1,217,688 records and `gold.fact_daily_price` 1,193,912 quotes, for 7 October to 6 December.

## Power BI report

[`powerbi/MandiFlow.pbip`](powerbi/MandiFlow.pbip) is a Power BI project: the semantic model is stored as TMDL and the report as JSON, so both are versioned and reviewed like the rest of the code. The model imports the gold star schema from a Databricks SQL warehouse, with the fact related to its four dimensions. The fact table's columns are hidden, so every number in the report comes from a measure.

The pictures show the sixty days above.

![Price trends: cards, daily price with its 7-day average, price by region and by state](docs/powerbi-price-trends.png)

**Price trends** follows one commodity, here onion: the daily average modal price with its 7-day average, the same by region, and the average by state. Both pages can be narrowed by date, state and region.

![Volatility: commodities ranked by volatility, a state by commodity heat map and a table of every commodity](docs/powerbi-volatility.png)

**Volatility** ranks the 15 most quoted commodities by how much their price moved, breaks the 8 most quoted down by state, and lists every commodity with its price, change and volatility.

| Measure | What it returns |
| --- | --- |
| `Avg Modal Price` | Mean modal price, in rupees per quintal |
| `Avg Modal Price 7D` | The same over the seven days ending on the last day that has prices |
| `Latest Price` | Mean modal price on the last day that has prices |
| `Price Change %` | Change from the first to the last day that has prices |
| `Price Volatility %` | Standard deviation of the daily mean price as a share of its mean; blank for fewer than five days |
| `Price Quotes`, `Markets Reporting`, `Commodities Traded`, `Days Reported` | Coverage counts |

The report counts 314 commodities where the pipeline counts 315. The source spells one of them both `kutki` and `Kutki`; silver keeps the source's casing, and Power BI compares text without regard to case.

To open it, set the three parameters (*Transform data > Edit parameters*) to your workspace host, the HTTP path of a SQL warehouse and the catalog name, then refresh. Power BI then asks how to sign in to Databricks; a personal access token (*Settings > Developer > Access tokens* in the workspace) works.

Refreshed from the SQL warehouse, the model loads all 1,183,373 fact rows and every dimension row. With onion in Bihar selected, the five cards show the same average, latest price, change, volatility and market count as the same calculations run in SQL on the gold tables.

## Tests and CI

```bash
cd databricks
pip install -r requirements-dev.txt     # needs Java 17
pytest
```

- **Transformations**: unit tests for every validation rule, the standardisation, de-duplication, surrogate keys, dimensions and calendar.
- **Pipeline**: the three layers run end to end on real Delta tables in a local Spark session: first load, re-run, corrected source, days in any order, quarantine, each quality gate, schema and constraint enforcement.
- **Data Factory definitions**: [`adf/tests`](adf/tests) checks that every dataset, pipeline and parameter reference resolves, that the API key never reaches run history, and that API pages are requested in a stable order. Data Factory itself reports these only when a pipeline runs.

GitHub Actions runs all of them on every push and pull request, lints with Ruff, compiles the Bicep template and builds the wheel.

## Repository layout

```
infra/main.bicep             Storage, Key Vault, Data Factory (with its linked services), Databricks, role assignments
adf/
  dataset/                   API dataset and landing dataset
  pipeline/                  pl_mandi_prices_daily, pl_mandi_prices_backfill
  trigger/                   Daily schedule
  tests/                     Static checks on the definitions
databricks/
  databricks.yml             Asset Bundle
  resources/                 Job definition: bronze -> silver -> gold
  setup/unity_catalog.sh     One-time Unity Catalog setup
  src/mandiflow/
    bronze.py                Read landed pages, check completeness
    silver.py                Standardise, validate, de-duplicate
    gold.py                  Dimensions, fact, trend view
    tables.py                Table definitions and the three idempotent writes
    jobs.py                  Task entry points and quality gates
    reference.py             State names, regions, price floor
  tests/
powerbi/
  MandiFlow.pbip             Open this in Power BI Desktop
  MandiFlow.SemanticModel/   Tables, relationships and measures (TMDL)
  MandiFlow.Report/          Pages and visuals (JSON)
docs/                        Report screenshots
```

## Deploying it

You need an Azure subscription, the Azure CLI, the Databricks CLI and a free API key from data.gov.in.

```bash
# 1. Infrastructure
az group create --name rg-mandiflow --location centralindia
az deployment group create --resource-group rg-mandiflow --template-file infra/main.bicep \
  --parameters developerObjectId=$(az ad signed-in-user show --query id -o tsv)

# 2. API key, into Key Vault (never into the repository)
az keyvault secret set --vault-name <keyVaultName> --name datagov-api-key --value <your key>

# 3. Unity Catalog and the job
STORAGE_ACCOUNT=<storageAccountName> ACCESS_CONNECTOR_ID=<accessConnectorId> ./databricks/setup/unity_catalog.sh
cd databricks
databricks bundle deploy -t prod --var landing_root=abfss://landing@<storageAccountName>.dfs.core.windows.net/mandi_prices

# 4. Tell Data Factory which job to start
az deployment group create --resource-group rg-mandiflow --template-file infra/main.bicep \
  --parameters developerObjectId=$(az ad signed-in-user show --query id -o tsv) databricksJobId=<job id>
```

Then run `pl_mandi_prices_backfill` for a date range, and start the trigger `tr_daily_0700_ist`.

## Limitations

- The source has no arrival quantities, so a state's daily price is the plain mean of its markets' modal prices, not a quantity-weighted one. For the same reason, two price rows for one quote are combined with a plain mean of their modal prices.
- Prices are assumed to be in rupees per quintal, as Agmarknet publishes them. The API has no unit field to verify this per record.
- Partitioning by day gives small partitions at this volume. It is what makes a day cheap to replace; at a much larger volume, monthly partitions or liquid clustering would be the better choice.
- Dimension members are never removed. If the source withdraws the only quote for a market, the market stays in `dim_market`.
- A page that the API answers with an empty result is caught by bronze and fails the run; the day then has to be run again.

## Data and licence

Price data: Agmarknet, Directorate of Marketing and Inspection, Government of India, via the Open Government Data Platform India, under the [Government Open Data License - India](https://www.data.gov.in/Godl). The code is released under the [MIT License](LICENSE).
