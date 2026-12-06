#!/usr/bin/env bash
# One-time Unity Catalog setup for MandiFlow. Run once after `infra/main.bicep`
# has been deployed, as a workspace admin, with the Databricks CLI signed in.
#
#   STORAGE_ACCOUNT=<storageAccountName output> \
#   ACCESS_CONNECTOR_ID=<accessConnectorId output> \
#   ./databricks/setup/unity_catalog.sh
#
# It creates:
#   storage credential  mandiflow_lake        the access connector's managed identity
#   external location   mandiflow_landing     the container Data Factory writes to
#   external location   mandiflow_lakehouse   the container the Delta tables live in
#   catalog             $CATALOG              managed tables stored in the lakehouse container
#
# Every step is skipped if its object already exists, so the script can be run again.
set -euo pipefail

: "${STORAGE_ACCOUNT:?name of the ADLS Gen2 account}"
: "${ACCESS_CONNECTOR_ID:?resource ID of the Databricks access connector}"
CATALOG="${CATALOG:-mandiflow}"

landing="abfss://landing@${STORAGE_ACCOUNT}.dfs.core.windows.net/"
lakehouse="abfss://lakehouse@${STORAGE_ACCOUNT}.dfs.core.windows.net/"

exists() { "$@" >/dev/null 2>&1; }

if ! exists databricks storage-credentials get mandiflow_lake; then
  databricks storage-credentials create --json "{
    \"name\": \"mandiflow_lake\",
    \"comment\": \"Managed identity of the MandiFlow access connector\",
    \"azure_managed_identity\": {\"access_connector_id\": \"${ACCESS_CONNECTOR_ID}\"}
  }" >/dev/null
  echo "created storage credential mandiflow_lake"
fi

if ! exists databricks external-locations get mandiflow_landing; then
  databricks external-locations create mandiflow_landing "$landing" mandiflow_lake \
    --comment "API pages as landed by Data Factory" >/dev/null
  echo "created external location mandiflow_landing"
fi

if ! exists databricks external-locations get mandiflow_lakehouse; then
  databricks external-locations create mandiflow_lakehouse "$lakehouse" mandiflow_lake \
    --comment "Bronze, silver and gold Delta tables" >/dev/null
  echo "created external location mandiflow_lakehouse"
fi

if ! exists databricks catalogs get "$CATALOG"; then
  databricks catalogs create "$CATALOG" --storage-root "${lakehouse}${CATALOG}" \
    --comment "MandiFlow: daily mandi prices in bronze, silver and gold" >/dev/null
  echo "created catalog $CATALOG"
fi

echo "Unity Catalog is ready: catalog $CATALOG, landing at ${landing}mandi_prices"
