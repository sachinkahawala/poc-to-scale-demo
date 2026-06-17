// The task queue. Standard tier: KEDA scaling and scheduled messages (the
// broker's delayed retry) both want it. The dead-letter queue is built in.
param location string
param tags object
param resourceToken string

resource namespace 'Microsoft.ServiceBus/namespaces@2024-01-01' = {
  name: 'sb-${resourceToken}'
  location: location
  tags: tags
  sku: { name: 'Standard', tier: 'Standard' }
}

// One queue per framework variant: a langgraph run must never be advanced by
// an msaf worker, and queue-per-consumer-group is the boring way to say so.
resource queues 'Microsoft.ServiceBus/namespaces/queues@2024-01-01' = [
  for framework in ['langgraph', 'msaf']: {
    parent: namespace
    name: 'tasks-${framework}'
    properties: {
      lockDuration: 'PT30S'
      maxDeliveryCount: 10
      deadLetteringOnMessageExpiration: true
      defaultMessageTimeToLive: 'P1D'
    }
  }
]

output namespaceName string = namespace.name
output queueNames array = [for (framework, i) in ['langgraph', 'msaf']: queues[i].name]
