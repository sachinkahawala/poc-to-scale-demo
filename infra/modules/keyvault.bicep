// Secrets live in Key Vault; the container apps read them with their managed
// identity (see containerapps.bicep). Nothing secret goes into app config.
param location string
param tags object
param resourceToken string
param openAiName string
param serviceBusNamespaceName string
param postgresFqdn string
@secure()
param postgresPassword string

resource openAi 'Microsoft.CognitiveServices/accounts@2024-10-01' existing = {
  name: openAiName
}

resource serviceBus 'Microsoft.ServiceBus/namespaces@2024-01-01' existing = {
  name: serviceBusNamespaceName
}

resource vault 'Microsoft.KeyVault/vaults@2023-07-01' = {
  name: 'kv-${resourceToken}'
  location: location
  tags: tags
  properties: {
    sku: { family: 'A', name: 'standard' }
    tenantId: tenant().tenantId
    enableRbacAuthorization: true
    enableSoftDelete: true
    softDeleteRetentionInDays: 7
  }
}

resource openAiKeySecret 'Microsoft.KeyVault/vaults/secrets@2023-07-01' = {
  parent: vault
  name: 'azure-openai-api-key'
  properties: { value: openAi.listKeys().key1 }
}

resource serviceBusConnSecret 'Microsoft.KeyVault/vaults/secrets@2023-07-01' = {
  parent: vault
  name: 'servicebus-connection-string'
  properties: {
    value: listKeys(
      '${serviceBus.id}/AuthorizationRules/RootManageSharedAccessKey',
      '2024-01-01'
    ).primaryConnectionString
  }
}

resource postgresPasswordSecret 'Microsoft.KeyVault/vaults/secrets@2023-07-01' = {
  parent: vault
  name: 'postgres-password'
  properties: { value: postgresPassword }
}

// The full DSN as one secret, because a container app env var maps to exactly
// one secret reference - no string assembly at the consuming end.
resource postgresDsnSecret 'Microsoft.KeyVault/vaults/secrets@2023-07-01' = {
  parent: vault
  name: 'postgres-dsn'
  properties: {
    value: 'postgresql://demo:${postgresPassword}@${postgresFqdn}:5432/demo?sslmode=require'
  }
}

output keyVaultName string = vault.name
