// The compute layer: per framework variant, one scheduler (single replica,
// internal ingress) and one worker (KEDA-scaled 0..N on queue depth). Plus a
// Container App Job so the same image answers one-shot CLI invocations
// (seed runs, approve reviews, replay, trace) from inside the environment.
param location string
param tags object
param resourceToken string
param logAnalyticsWorkspaceId string
param applicationInsightsConnectionString string
param keyVaultName string
param openAiEndpoint string
param decideModelDeployment string
param enrichModelDeployment string
param serviceBusNamespaceName string
param postgresFqdn string

var frameworks = ['langgraph', 'msaf']
var placeholderImage = 'mcr.microsoft.com/azuredocs/containerapps-helloworld:latest'
func schedulerAppName(framework string, token string) string => 'sched-${framework}-${token}'

resource keyVault 'Microsoft.KeyVault/vaults@2023-07-01' existing = {
  name: keyVaultName
}

resource identity 'Microsoft.ManagedIdentity/userAssignedIdentities@2023-01-31' = {
  name: 'id-${resourceToken}'
  location: location
  tags: tags
}

// Key Vault Secrets User: the apps resolve their secrets at startup.
resource kvSecretsUser 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(keyVault.id, identity.id, 'kv-secrets-user')
  scope: keyVault
  properties: {
    principalId: identity.properties.principalId
    principalType: 'ServicePrincipal'
    roleDefinitionId: subscriptionResourceId(
      'Microsoft.Authorization/roleDefinitions',
      '4633458b-17de-408a-b874-0445c86b69e6'
    )
  }
}

resource registry 'Microsoft.ContainerRegistry/registries@2023-11-01-preview' = {
  // uniqueString() always yields 13 chars; the linter can't know that.
  #disable-next-line BCP334
  name: 'cr${resourceToken}'
  location: location
  tags: tags
  sku: { name: 'Basic' }
}

resource acrPull 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(registry.id, identity.id, 'acr-pull')
  scope: registry
  properties: {
    principalId: identity.properties.principalId
    principalType: 'ServicePrincipal'
    roleDefinitionId: subscriptionResourceId(
      'Microsoft.Authorization/roleDefinitions',
      '7f951dda-4ed3-4680-a7ca-43fe172d538d'
    )
  }
}

resource environment 'Microsoft.App/managedEnvironments@2024-03-01' = {
  name: 'cae-${resourceToken}'
  location: location
  tags: tags
  properties: {
    appLogsConfiguration: {
      destination: 'log-analytics'
      logAnalyticsConfiguration: {
        customerId: reference(logAnalyticsWorkspaceId, '2023-09-01').customerId
        sharedKey: listKeys(logAnalyticsWorkspaceId, '2023-09-01').primarySharedKey
      }
    }
  }
}

var kvUri = 'https://${keyVaultName}${az.environment().suffixes.keyvaultDns}/secrets'

var commonSecrets = [
  {
    name: 'azure-openai-api-key'
    keyVaultUrl: '${kvUri}/azure-openai-api-key'
    identity: identity.id
  }
  {
    name: 'servicebus-connection-string'
    keyVaultUrl: '${kvUri}/servicebus-connection-string'
    identity: identity.id
  }
  {
    name: 'postgres-dsn'
    keyVaultUrl: '${kvUri}/postgres-dsn'
    identity: identity.id
  }
]

func commonEnv(framework string, aoaiEndpoint string, decideDeployment string,
               enrichDeployment string, appInsights string) array => [
  { name: 'DEMO_STATE_BACKEND', value: 'postgres' }
  { name: 'DEMO_BROKER_BACKEND', value: 'servicebus' }
  { name: 'DEMO_FRAMEWORK', value: framework }
  { name: 'DEMO_DATA_DIR', value: '/tmp/demo-data' }
  { name: 'POSTGRES_DSN', secretRef: 'postgres-dsn' }
  { name: 'SERVICEBUS_CONNECTION_STRING', secretRef: 'servicebus-connection-string' }
  { name: 'SERVICEBUS_QUEUE', value: 'tasks-${framework}' }
  { name: 'AZURE_OPENAI_ENDPOINT', value: aoaiEndpoint }
  { name: 'AZURE_OPENAI_API_KEY', secretRef: 'azure-openai-api-key' }
  { name: 'MODEL_DEPLOYMENT_GPT_4O', value: enrichDeployment }
  { name: 'MODEL_DEPLOYMENT_GPT_4O_MINI', value: decideDeployment }
  { name: 'APPLICATIONINSIGHTS_CONNECTION_STRING', value: appInsights }
]

resource schedulers 'Microsoft.App/containerApps@2024-03-01' = [
  for framework in frameworks: {
    // Container App names max out at 32 characters. `scheduler-langgraph-${resourceToken}`
    // is 33 chars, so use a shorter Azure resource name while keeping the
    // azd-service-name tag as `scheduler-${framework}` for azd service mapping.
    name: schedulerAppName(framework, resourceToken)
    location: location
    tags: union(tags, { 'azd-service-name': 'scheduler-${framework}' })
    identity: {
      type: 'UserAssigned'
      userAssignedIdentities: { '${identity.id}': {} }
    }
    properties: {
      managedEnvironmentId: environment.id
      configuration: {
        ingress: {
          external: false // reachable only inside the environment (and via the CLI job)
          targetPort: 8400
        }
        secrets: commonSecrets
        registries: [{ server: registry.properties.loginServer, identity: identity.id }]
      }
      template: {
        containers: [
          {
            name: 'scheduler'
            image: placeholderImage
            command: ['demo', 'scheduler', '--framework', framework]
            env: commonEnv(framework, openAiEndpoint, decideModelDeployment,
                           enrichModelDeployment, applicationInsightsConnectionString)
            resources: { cpu: json('0.25'), memory: '0.5Gi' }
          }
        ]
        scale: { minReplicas: 1, maxReplicas: 1 }
      }
    }
  }
]

resource workers 'Microsoft.App/containerApps@2024-03-01' = [
  for framework in frameworks: {
    name: 'worker-${framework}-${resourceToken}'
    location: location
    tags: union(tags, { 'azd-service-name': 'worker-${framework}' })
    identity: {
      type: 'UserAssigned'
      userAssignedIdentities: { '${identity.id}': {} }
    }
    properties: {
      managedEnvironmentId: environment.id
      configuration: {
        secrets: commonSecrets
        registries: [{ server: registry.properties.loginServer, identity: identity.id }]
      }
      template: {
        containers: [
          {
            name: 'worker'
            image: placeholderImage
            command: ['demo', 'worker', '--framework', framework]
            env: commonEnv(framework, openAiEndpoint, decideModelDeployment,
                           enrichModelDeployment, applicationInsightsConnectionString)
            resources: { cpu: json('0.5'), memory: '1Gi' }
          }
        ]
        scale: {
          minReplicas: 0 // scale to zero: a worker is nobody until the queue says otherwise
          maxReplicas: 5
          rules: [
            {
              name: 'queue-depth'
              custom: {
                type: 'azure-servicebus'
                metadata: {
                  queueName: 'tasks-${framework}'
                  namespace: serviceBusNamespaceName
                  messageCount: '1'
                }
                auth: [
                  { secretRef: 'servicebus-connection-string', triggerParameter: 'connection' }
                ]
              }
            }
          ]
        }
      }
    }
  }
]

resource cliJob 'Microsoft.App/jobs@2024-03-01' = {
  name: 'cli-${resourceToken}'
  location: location
  tags: union(tags, { 'azd-service-name': 'cli' })
  identity: {
    type: 'UserAssigned'
    userAssignedIdentities: { '${identity.id}': {} }
  }
  properties: {
    environmentId: environment.id
    configuration: {
      triggerType: 'Manual'
      replicaTimeout: 600
      manualTriggerConfig: { parallelism: 1, replicaCompletionCount: 1 }
      secrets: commonSecrets
      registries: [{ server: registry.properties.loginServer, identity: identity.id }]
    }
    template: {
      containers: [
        {
          name: 'cli'
          image: placeholderImage
          command: ['demo', 'runs'] // override per invocation: az containerapp job start --command
          env: union(
            commonEnv('langgraph', openAiEndpoint, decideModelDeployment,
                      enrichModelDeployment, applicationInsightsConnectionString),
            [{ name: 'SCHEDULER_URL', value: 'http://${schedulerAppName('langgraph', resourceToken)}' }]
          )
          resources: { cpu: json('0.25'), memory: '0.5Gi' }
        }
      ]
    }
  }
}

output registryEndpoint string = registry.properties.loginServer
output environmentName string = environment.name
output postgresNote string = 'state at ${postgresFqdn}'
