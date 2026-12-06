"""Static checks on the Data Factory definitions.

Data Factory only reports a broken reference or an undeclared parameter when
the pipeline runs. These tests report it on the pull request instead.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterator
from pathlib import Path

import pytest

ADF = Path(__file__).resolve().parents[1]
BICEP = (ADF.parent / "infra" / "main.bicep").read_text(encoding="utf-8")


def load(kind: str) -> dict[str, dict]:
    return {path.stem: json.loads(path.read_text(encoding="utf-8")) for path in sorted((ADF / kind).glob("*.json"))}


DATASETS = load("dataset")
PIPELINES = load("pipeline")
TRIGGERS = load("trigger")
EVERYTHING = {**DATASETS, **PIPELINES, **TRIGGERS}

# Linked services and global parameters are declared in the Bicep template.
LINKED_SERVICES = set(re.findall(r"name: '(ls_[a-z_]+)'", BICEP))
GLOBAL_PARAMETERS = set(re.findall(r"^    ([a-z_]+): \{\n      type: 'String'", BICEP, flags=re.MULTILINE))


def activities(pipeline: dict) -> Iterator[dict]:
    """Every activity of a pipeline, including the ones inside a ForEach."""
    pending = list(pipeline["properties"]["activities"])
    while pending:
        activity = pending.pop()
        yield activity
        pending.extend(activity.get("typeProperties", {}).get("activities", []))


def text(definition: object) -> str:
    return json.dumps(definition)


def test_definitions_were_found():
    assert len(DATASETS) == 2
    assert len(PIPELINES) == 2
    assert len(TRIGGERS) == 1
    assert {"ls_lake", "ls_datagov_api", "ls_databricks"} <= LINKED_SERVICES
    assert {"key_vault_uri", "databricks_job_id"} <= GLOBAL_PARAMETERS


@pytest.mark.parametrize("name", EVERYTHING)
def test_name_matches_file_name(name):
    assert EVERYTHING[name]["name"] == name


@pytest.mark.parametrize("name", EVERYTHING)
def test_linked_services_exist(name):
    referenced = set(re.findall(r'"referenceName": "(ls_[a-z_]+)"', text(EVERYTHING[name])))
    assert referenced <= LINKED_SERVICES


@pytest.mark.parametrize("name", EVERYTHING)
def test_global_parameters_exist(name):
    used = set(re.findall(r"globalParameters\.([a-z_]+)", text(EVERYTHING[name])))
    assert used <= GLOBAL_PARAMETERS


@pytest.mark.parametrize("name", DATASETS)
def test_dataset_uses_only_its_declared_parameters(name):
    dataset = DATASETS[name]["properties"]
    used = set(re.findall(r"dataset\(\)\.([a-z_]+)", text(dataset["typeProperties"])))
    assert used == set(dataset["parameters"])


@pytest.mark.parametrize("name", PIPELINES)
def test_pipeline_uses_only_its_declared_parameters(name):
    pipeline = PIPELINES[name]["properties"]
    used = set(re.findall(r"pipeline\(\)\.parameters\.([a-z_]+)", text(pipeline["activities"])))
    assert used <= set(pipeline["parameters"])


@pytest.mark.parametrize("name", PIPELINES)
def test_activity_dependencies_exist(name):
    top_level = {activity["name"] for activity in PIPELINES[name]["properties"]["activities"]}
    for activity in PIPELINES[name]["properties"]["activities"]:
        assert {dependency["activity"] for dependency in activity.get("dependsOn", [])} <= top_level
    referenced = set(re.findall(r"activity\('([^']+)'\)", text(PIPELINES[name])))
    assert referenced <= top_level


@pytest.mark.parametrize("name", PIPELINES)
def test_datasets_get_exactly_their_parameters(name):
    for activity in activities(PIPELINES[name]):
        for reference in activity.get("inputs", []) + activity.get("outputs", []):
            dataset = DATASETS[reference["referenceName"]]["properties"]
            assert set(reference["parameters"]) == set(dataset["parameters"]), activity["name"]


@pytest.mark.parametrize("name", PIPELINES)
def test_called_pipelines_get_parameters_they_declare(name):
    for activity in activities(PIPELINES[name]):
        if activity["type"] == "ExecutePipeline":
            called = PIPELINES[activity["typeProperties"]["pipeline"]["referenceName"]]["properties"]
            assert set(activity["typeProperties"]["parameters"]) <= set(called["parameters"])


def test_trigger_starts_an_existing_pipeline_with_its_parameters():
    for trigger in TRIGGERS.values():
        for target in trigger["properties"]["pipelines"]:
            pipeline = PIPELINES[target["pipelineReference"]["referenceName"]]["properties"]
            required = {name for name, spec in pipeline["parameters"].items() if "defaultValue" not in spec}
            assert required <= set(target["parameters"]) <= set(pipeline["parameters"])


def test_api_key_never_appears_in_run_history():
    daily = PIPELINES["pl_mandi_prices_daily"]
    by_name = {activity["name"]: activity for activity in activities(daily)}
    assert by_name["Get API key"]["policy"]["secureOutput"] is True
    for activity in by_name.values():
        if "activities" in activity["typeProperties"]:
            continue  # a ForEach has no policy of its own; the activities inside it are checked
        if "activity('Get API key').output" in text([activity["typeProperties"], activity.get("inputs", [])]):
            assert activity["policy"]["secureInput"] is True, activity["name"]
    # A failed copy quotes its request URL in the error message unless its
    # output is hidden as well as its input.
    copy = by_name["Copy page to landing"]
    assert (copy["policy"]["secureInput"], copy["policy"]["secureOutput"]) == (True, True)


def test_no_key_is_stored_in_the_definitions():
    for name, definition in EVERYTHING.items():
        assert not re.search(r"[0-9a-f]{40,}", text(definition)), name
    assert not re.search(r"api-key=[0-9a-f]", BICEP)


def test_api_pages_are_requested_in_a_stable_order():
    url = DATASETS["ds_datagov_mandi_prices"]["properties"]["typeProperties"]["relativeUrl"]["value"]
    # Six fields identify a price quote, but some quotes come as two rows with
    # different prices. The prices break those ties, so only identical rows can
    # change places between two pages, and that loses nothing.
    assert re.findall(r"sort\[([A-Za-z_]+)\]=asc", url) == [
        "State",
        "District",
        "Market",
        "Commodity",
        "Variety",
        "Grade",
        "Min_Price",
        "Max_Price",
        "Modal_Price",
    ]


def test_every_page_is_retried_on_its_own():
    daily = PIPELINES["pl_mandi_prices_daily"]
    copies = [activity for activity in activities(daily) if activity["type"] == "Copy"]
    assert len(copies) == 1
    assert copies[0]["policy"]["retry"] >= 3
    assert "paginationRules" not in copies[0]["typeProperties"]["source"]
