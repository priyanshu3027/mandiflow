// MandiFlow infrastructure: storage, key vault, data factory, Databricks.
//
//   az group create --name rg-mandiflow --location centralindia
//   az deployment group create --resource-group rg-mandiflow \
//     --template-file infra/main.bicep \
//     --parameters developerObjectId=$(az ad signed-in-user show --query id -o tsv)
//
// Nothing here stores a secret. Services reach each other with managed
// identities and role assignments; the data.gov.in API key is put into the
// key vault separately (see README).

targetScope = 'resourceGroup'

@description('Region for every resource.')
param location string = resourceGroup().location

@description('Suffix that makes globally unique names unique. Defaults to a hash of the resource group.')
@minLength(4)
@maxLength(8)
param suffix string = substring(uniqueString(resourceGroup().id), 0, 6)

@description('Object ID of the person deploying. Gets data access to the lake and may set key vault secrets.')
param developerObjectId string

@description('Pricing tier of the Databricks workspace. Premium is needed for Unity Catalog.')
@allowed(['premium', 'trial'])
param databricksSku string = 'premium'

@description('ID of the Databricks job the pipeline starts. It exists only after the bundle in databricks/ is deployed, so the first deployment leaves it at 0 and a second one passes the real ID.')
param databricksJobId string = '0'

var storageAccountName = 'stmandiflow${suffix}'
var keyVaultName = 'kv-mandiflow-${suffix}'
var dataFactoryName = 'adf-mandiflow-${suffix}'
var workspaceName = 'dbw-mandiflow-${suffix}'
var accessConnectorName = 'dbac-mandiflow-${suffix}'
var managedResourceGroupName = '${resourceGroup().name}-dbw-managed'

// Built-in role definitions.
var roles = {
  storageBlobDataContributor: 'ba92f5b4-2d11-453d-a403-e96b0029c9fe'
  keyVaultSecretsUser: '4633458b-17de-408a-b874-0445c86b69e6'
  keyVaultSecretsOfficer: 'b86a8fe4-44ce-4948-aee5-eccb2c155cd7'
  contributor: 'b24988ac-6180-42a0-ab88-20f7382dd24c'
}

// ---------------------------------------------------------------------------
// ADLS Gen2: one container for files as they arrive from the API, one for the
// Delta lakehouse (bronze, silver, gold).
// ---------------------------------------------------------------------------
resource storage 'Microsoft.Storage/storageAccounts@2023-05-01' = {
  name: storageAccountName
  location: location
  sku: {
    name: 'Standard_LRS'
  }
  kind: 'StorageV2'
  properties: {
    isHnsEnabled: true
    minimumTlsVersion: 'TLS1_2'
    allowBlobPublicAccess: false
    // Access is by Microsoft Entra identity only; account keys are switched off.
    allowSharedKeyAccess: false
    supportsHttpsTrafficOnly: true
  }
}

resource blobService 'Microsoft.Storage/storageAccounts/blobServices@2023-05-01' = {
  parent: storage
  name: 'default'
}

resource landingContainer 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-05-01' = {
  parent: blobService
  name: 'landing'
}

resource lakehouseContainer 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-05-01' = {
  parent: blobService
  name: 'lakehouse'
}

// ---------------------------------------------------------------------------
// Key vault for the data.gov.in API key.
// ---------------------------------------------------------------------------
resource keyVault 'Microsoft.KeyVault/vaults@2023-07-01' = {
  name: keyVaultName
  location: location
  properties: {
    sku: {
      family: 'A'
      name: 'standard'
    }
    tenantId: subscription().tenantId
    enableRbacAuthorization: true
    enableSoftDelete: true
    softDeleteRetentionInDays: 7
  }
}

// ---------------------------------------------------------------------------
// Data Factory: ingestion and orchestration. Its managed identity is what it
// uses to write to the lake, read the secret and start the Databricks job.
// ---------------------------------------------------------------------------
resource dataFactory 'Microsoft.DataFactory/factories@2018-06-01' = {
  name: dataFactoryName
  location: location
  identity: {
    type: 'SystemAssigned'
  }
}

// Values the pipelines need that differ between deployments.
resource factoryParameters 'Microsoft.DataFactory/factories/globalParameters@2018-06-01' = {
  parent: dataFactory
  name: 'default'
  properties: {
    key_vault_uri: {
      type: 'String'
      value: keyVault.properties.vaultUri
    }
    databricks_job_id: {
      type: 'String'
      value: databricksJobId
    }
  }
}

// Linked services. None of them holds a credential: the factory signs in to
// the lake and to Databricks with its managed identity, and the API is public.
resource lakeLinkedService 'Microsoft.DataFactory/factories/linkedservices@2018-06-01' = {
  parent: dataFactory
  name: 'ls_lake'
  properties: {
    description: 'ADLS Gen2 account of the lakehouse, reached with the managed identity of the factory.'
    type: 'AzureBlobFS'
    typeProperties: {
      url: storage.properties.primaryEndpoints.dfs
    }
  }
}

resource apiLinkedService 'Microsoft.DataFactory/factories/linkedservices@2018-06-01' = {
  parent: dataFactory
  name: 'ls_datagov_api'
  properties: {
    description: 'Open Government Data Platform India API. The key is sent as a query parameter, read from Key Vault at run time.'
    type: 'RestService'
    typeProperties: {
      url: 'https://api.data.gov.in/'
      enableServerCertificateValidation: true
      authenticationType: 'Anonymous'
    }
  }
}

resource databricksLinkedService 'Microsoft.DataFactory/factories/linkedservices@2018-06-01' = {
  parent: dataFactory
  name: 'ls_databricks'
  properties: {
    description: 'Databricks workspace, reached with the managed identity of the factory.'
    type: 'AzureDatabricks'
    typeProperties: {
      domain: 'https://${workspace.properties.workspaceUrl}'
      authentication: 'MSI'
      workspaceResourceId: workspace.id
    }
  }
}

// Datasets, pipelines and the trigger are kept as Data Factory JSON in adf/,
// the same format Data Factory Studio reads and writes, and loaded from there.
var apiDataset = loadJsonContent('../adf/dataset/ds_datagov_mandi_prices.json')
var landingDataset = loadJsonContent('../adf/dataset/ds_landing_mandi_prices.json')
var dailyPipeline = loadJsonContent('../adf/pipeline/pl_mandi_prices_daily.json')
var backfillPipeline = loadJsonContent('../adf/pipeline/pl_mandi_prices_backfill.json')
var dailyTrigger = loadJsonContent('../adf/trigger/tr_daily_0700_ist.json')

resource apiDatasetResource 'Microsoft.DataFactory/factories/datasets@2018-06-01' = {
  parent: dataFactory
  name: apiDataset.name
  properties: any(apiDataset.properties)
  dependsOn: [
    apiLinkedService
  ]
}

resource landingDatasetResource 'Microsoft.DataFactory/factories/datasets@2018-06-01' = {
  parent: dataFactory
  name: landingDataset.name
  properties: any(landingDataset.properties)
  dependsOn: [
    lakeLinkedService
  ]
}

resource dailyPipelineResource 'Microsoft.DataFactory/factories/pipelines@2018-06-01' = {
  parent: dataFactory
  name: dailyPipeline.name
  properties: any(dailyPipeline.properties)
  dependsOn: [
    apiDatasetResource
    landingDatasetResource
    databricksLinkedService
    factoryParameters
  ]
}

resource backfillPipelineResource 'Microsoft.DataFactory/factories/pipelines@2018-06-01' = {
  parent: dataFactory
  name: backfillPipeline.name
  properties: any(backfillPipeline.properties)
  dependsOn: [
    dailyPipelineResource
  ]
}

// Deployed stopped. Start it once the first run has succeeded (see README).
resource dailyTriggerResource 'Microsoft.DataFactory/factories/triggers@2018-06-01' = {
  parent: dataFactory
  name: dailyTrigger.name
  properties: any(dailyTrigger.properties)
  dependsOn: [
    backfillPipelineResource
  ]
}

// ---------------------------------------------------------------------------
// Databricks workspace, and the access connector whose managed identity Unity
// Catalog uses to read and write the lake.
// ---------------------------------------------------------------------------
resource workspace 'Microsoft.Databricks/workspaces@2024-05-01' = {
  name: workspaceName
  location: location
  sku: {
    name: databricksSku
  }
  properties: {
    managedResourceGroupId: subscriptionResourceId('Microsoft.Resources/resourceGroups', managedResourceGroupName)
  }
}

resource accessConnector 'Microsoft.Databricks/accessConnectors@2024-05-01' = {
  name: accessConnectorName
  location: location
  identity: {
    type: 'SystemAssigned'
  }
}

// ---------------------------------------------------------------------------
// Role assignments.
// ---------------------------------------------------------------------------
resource adfWritesToLake 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  scope: storage
  name: guid(storage.id, dataFactory.id, roles.storageBlobDataContributor)
  properties: {
    principalId: dataFactory.identity.principalId
    principalType: 'ServicePrincipal'
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roles.storageBlobDataContributor)
  }
}

resource databricksReadsAndWritesLake 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  scope: storage
  name: guid(storage.id, accessConnector.id, roles.storageBlobDataContributor)
  properties: {
    principalId: accessConnector.identity.principalId
    principalType: 'ServicePrincipal'
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roles.storageBlobDataContributor)
  }
}

resource adfReadsSecrets 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  scope: keyVault
  name: guid(keyVault.id, dataFactory.id, roles.keyVaultSecretsUser)
  properties: {
    principalId: dataFactory.identity.principalId
    principalType: 'ServicePrincipal'
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roles.keyVaultSecretsUser)
  }
}

// Contributor on the workspace lets the factory's identity call the Jobs API.
resource adfRunsDatabricksJobs 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  scope: workspace
  name: guid(workspace.id, dataFactory.id, roles.contributor)
  properties: {
    principalId: dataFactory.identity.principalId
    principalType: 'ServicePrincipal'
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roles.contributor)
  }
}

resource developerBrowsesLake 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  scope: storage
  name: guid(storage.id, developerObjectId, roles.storageBlobDataContributor)
  properties: {
    principalId: developerObjectId
    principalType: 'User'
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roles.storageBlobDataContributor)
  }
}

resource developerSetsSecrets 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  scope: keyVault
  name: guid(keyVault.id, developerObjectId, roles.keyVaultSecretsOfficer)
  properties: {
    principalId: developerObjectId
    principalType: 'User'
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roles.keyVaultSecretsOfficer)
  }
}

output storageAccountName string = storage.name
output storageDfsEndpoint string = storage.properties.primaryEndpoints.dfs
output keyVaultName string = keyVault.name
output keyVaultUri string = keyVault.properties.vaultUri
output dataFactoryName string = dataFactory.name
output workspaceName string = workspace.name
output workspaceUrl string = 'https://${workspace.properties.workspaceUrl}'
output workspaceResourceId string = workspace.id
output accessConnectorId string = accessConnector.id
