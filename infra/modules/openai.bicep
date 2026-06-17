// Azure OpenAI account plus one model deployment shared by both workflow LLM
// nodes. The workflow definition still names logical models; Container Apps map
// those logical names to this deployment through MODEL_DEPLOYMENT_* env vars.
// `location` intentionally comes from main.bicep's openAiLocation parameter,
// not the primary stack location, because Azure OpenAI quota is regional.
param location string
param tags object
param resourceToken string
param modelName string
param modelVersion string
param deploymentName string
param deploymentCapacity int

resource account 'Microsoft.CognitiveServices/accounts@2024-10-01' = {
  name: 'aoai-${resourceToken}'
  location: location
  tags: tags
  kind: 'OpenAI'
  sku: { name: 'S0' }
  properties: {
    customSubDomainName: 'aoai-${resourceToken}'
    publicNetworkAccess: 'Enabled'
  }
}

resource workflowDeployment 'Microsoft.CognitiveServices/accounts/deployments@2024-10-01' = {
  parent: account
  name: deploymentName
  sku: { name: 'GlobalStandard', capacity: deploymentCapacity }
  properties: {
    model: {
      format: 'OpenAI'
      name: modelName
      version: modelVersion
    }
  }
}

output accountName string = account.name
output endpoint string = account.properties.endpoint
output decideDeploymentName string = workflowDeployment.name
output enrichDeploymentName string = workflowDeployment.name
