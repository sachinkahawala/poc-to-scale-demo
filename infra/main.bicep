// One `azd up` provisions the whole demo: resource group, observability,
// Postgres (durable state), Service Bus (task queue + DLQ), Azure OpenAI,
// Key Vault, and Container Apps for the scheduler and the workers.
targetScope = 'subscription'

@minLength(1)
@maxLength(20)
@description('Environment name, used to derive resource names (azd env name).')
param environmentName string

@minLength(1)
@description('Primary location for all resources.')
param location string

@description('Azure OpenAI location. Kept separate because model quota is regional; keep the rest of the stack near users and place OpenAI where this subscription has model quota.')
param openAiLocation string = 'eastus2'

@description('Azure OpenAI model deployed for both workflow LLM nodes.')
param workflowModelName string = 'gpt-4.1-mini'
param workflowModelVersion string = '2025-04-14'
param workflowDeploymentName string = 'gpt-4-1-mini'
param workflowModelCapacity int = 10

@description('Postgres administrator password.')
@secure()
param postgresPassword string

var tags = { 'azd-env-name': environmentName, repo: 'poc-to-scale-demo' }
var resourceToken = toLower(uniqueString(subscription().id, environmentName, location))

resource rg 'Microsoft.Resources/resourceGroups@2024-03-01' = {
  name: 'rg-${environmentName}'
  location: location
  tags: tags
}

module monitoring 'modules/monitoring.bicep' = {
  name: 'monitoring'
  scope: rg
  params: {
    location: location
    tags: tags
    resourceToken: resourceToken
  }
}

module openai 'modules/openai.bicep' = {
  name: 'openai'
  scope: rg
  params: {
    location: openAiLocation
    tags: tags
    resourceToken: resourceToken
    modelName: workflowModelName
    modelVersion: workflowModelVersion
    deploymentName: workflowDeploymentName
    deploymentCapacity: workflowModelCapacity
  }
}

module servicebus 'modules/servicebus.bicep' = {
  name: 'servicebus'
  scope: rg
  params: {
    location: location
    tags: tags
    resourceToken: resourceToken
  }
}

module postgres 'modules/postgres.bicep' = {
  name: 'postgres'
  scope: rg
  params: {
    location: location
    tags: tags
    resourceToken: resourceToken
    administratorPassword: postgresPassword
  }
}

module keyvault 'modules/keyvault.bicep' = {
  name: 'keyvault'
  scope: rg
  params: {
    location: location
    tags: tags
    resourceToken: resourceToken
    openAiName: openai.outputs.accountName
    serviceBusNamespaceName: servicebus.outputs.namespaceName
    postgresFqdn: postgres.outputs.fqdn
    postgresPassword: postgresPassword
  }
}

module containerapps 'modules/containerapps.bicep' = {
  name: 'containerapps'
  scope: rg
  params: {
    location: location
    tags: tags
    resourceToken: resourceToken
    logAnalyticsWorkspaceId: monitoring.outputs.logAnalyticsWorkspaceId
    applicationInsightsConnectionString: monitoring.outputs.applicationInsightsConnectionString
    keyVaultName: keyvault.outputs.keyVaultName
    openAiEndpoint: openai.outputs.endpoint
    decideModelDeployment: openai.outputs.decideDeploymentName
    enrichModelDeployment: openai.outputs.enrichDeploymentName
    serviceBusNamespaceName: servicebus.outputs.namespaceName
    postgresFqdn: postgres.outputs.fqdn
  }
}

output AZURE_LOCATION string = location
output AZURE_OPENAI_LOCATION string = openAiLocation
output AZURE_RESOURCE_GROUP string = rg.name
output AZURE_CONTAINER_REGISTRY_ENDPOINT string = containerapps.outputs.registryEndpoint
output AZURE_OPENAI_ENDPOINT string = openai.outputs.endpoint
output APPLICATIONINSIGHTS_CONNECTION_STRING string = monitoring.outputs.applicationInsightsConnectionString
output SERVICEBUS_NAMESPACE string = servicebus.outputs.namespaceName
output POSTGRES_FQDN string = postgres.outputs.fqdn
